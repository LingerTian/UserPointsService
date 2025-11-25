using System.Text.Json;
using System.Threading.Tasks.Dataflow;
using Polly;
using Polly.Retry;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using UserPointsService.Core.Models;
using UserPointsService.Core.Models.Events;
using UserPointsService.Core.Exceptions;
using UserPointsService.Core.Services;

namespace UserPointsService.Core.Services
{
    /// <summary>
    /// 用户积分服务
    /// </summary>
    public class UserPsService : IDisposable
    {
        private readonly IPointsCalculator _pointsCalculator;
        private readonly IUserRepository _userRepository;
        private readonly IExternalRewardService _rewardService;
        private readonly ILogger<UserPsService> _logger;
        private readonly CacheOptions _cacheOptions;

        // 静态缓存，使用WeakReference避免内存泄漏
        private static readonly Dictionary<string, WeakReference<UserPoints>> _staticPointsCache = new Dictionary<string, WeakReference<UserPoints>>();
        private static readonly object _cacheLock = new object();
        private static int _cacheHits = 0;
        private static int _cacheMisses = 0;

        // 事件订阅，使用弱引用字典避免内存泄漏
        private readonly Dictionary<Delegate, WeakReference<Delegate>> _pointsUpdatedSubscribers = new Dictionary<Delegate, WeakReference<Delegate>>();
        private readonly Dictionary<Delegate, WeakReference<Delegate>> _pointsExpiredSubscribers = new Dictionary<Delegate, WeakReference<Delegate>>();
        private readonly object _eventLock = new object();

        public event EventHandler<PointsUpdatedEventArgs>? PointsUpdated
        {
            add
            {
                if (value == null) return;
                lock (_eventLock)
                {
                    _pointsUpdatedSubscribers[value] = new WeakReference<Delegate>(value);
                }
            }
            remove
            {
                if (value == null) return;
                lock (_eventLock)
                {
                    _pointsUpdatedSubscribers.Remove(value);
                }
            }
        }

        public event EventHandler<PointsExpiredEventArgs>? PointsExpired
        {
            add
            {
                if (value == null) return;
                lock (_eventLock)
                {
                    _pointsExpiredSubscribers[value] = new WeakReference<Delegate>(value);
                }
            }
            remove
            {
                if (value == null) return;
                lock (_eventLock)
                {
                    _pointsExpiredSubscribers.Remove(value);
                }
            }
        }

        private bool _disposed = false;
        private readonly Timer? _cleanupTimer;
        private readonly Policy _retryPolicy;
        private readonly SemaphoreSlim _batchSemaphore = new SemaphoreSlim(10); // 限制批量操作并发度

        public UserPsService(
            IPointsCalculator pointsCalculator,
            IUserRepository userRepository,
            IExternalRewardService rewardService,
            ILogger<UserPsService> logger,
            IOptions<CacheOptions>? cacheOptions = null)
        {
            _pointsCalculator = pointsCalculator ?? throw new ArgumentNullException(nameof(pointsCalculator));
            _userRepository = userRepository ?? throw new ArgumentNullException(nameof(userRepository));
            _rewardService = rewardService ?? throw new ArgumentNullException(nameof(rewardService));
            _logger = logger ?? throw new ArgumentNullException(nameof(logger));
            _cacheOptions = cacheOptions?.Value ?? new CacheOptions();

            // 事件订阅
            _rewardService.RewardGranted += OnRewardGranted;

            // 设置定时清理任务
            _cleanupTimer = new Timer(CleanupExpiredPoints, null,
                TimeSpan.Zero, _cacheOptions.CleanupInterval);

            // 配置重试策略：最多重试3次，每次重试间隔指数增加
            _retryPolicy = Policy
                .Handle<HttpRequestException>()
                .Or<TimeoutException>()
                .Or<RepositoryException>()
                .WaitAndRetry(
                    retryCount: 3,
                    sleepDurationProvider: retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)),
                    onRetry: (exception, timespan, retryAttempt, context) =>
                    {
                        _logger.LogWarning(exception, "Retry {RetryAttempt} for operation {OperationKey} after {Delay}ms",
                            retryAttempt, context.OperationKey, timespan.TotalMilliseconds);
                    });
        }

        /// <summary>
        /// 为用户添加积分
        /// </summary>
        public async Task<AddPointsResult> AddPointsAsync(string userId, PointsRequest request)
        {
            if (string.IsNullOrEmpty(userId))
                throw new ArgumentNullException(nameof(userId), "User ID cannot be null or empty");

            if (request == null)
                throw new ArgumentNullException(nameof(request));

            if (string.IsNullOrEmpty(request.ActionType))
                throw new ArgumentException("ActionType cannot be null or empty", nameof(request.ActionType));

            if (request.Amount <= 0)
                throw new ArgumentException("Amount must be greater than 0", nameof(request.Amount));

            try
            {
                return await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    context["OperationKey"] = $"AddPoints_{userId}_{request.ActionType}";
                    _logger.LogInformation("Adding points for user {UserId}, action: {ActionType}",
                        userId, request.ActionType);

                    // 外部服务调用 - 网络超时和重试
                    var user = await _userRepository.GetUserAsync(userId);

                    if (user == null)
                    {
                        _logger.LogWarning("User not found: {UserId}", userId);
                        return new AddPointsResult { Success = false, Error = "User not found" };
                    }

                    if (!user.IsActive)
                    {
                        _logger.LogWarning("User is inactive: {UserId}", userId);
                        return new AddPointsResult { Success = false, Error = "User account is inactive" };
                    }

                    //异步操作中的异常处理
                    var pointsToAdd = await _pointsCalculator.CalculatePointsAsync(request);

                    if (pointsToAdd <= 0)
                    {
                        _logger.LogWarning("Invalid points calculated: {Points} for user {UserId}", pointsToAdd, userId);
                        return new AddPointsResult { Success = false, Error = "Invalid points amount" };
                    }

                    var newBalance = user.CurrentPoints + pointsToAdd;

                    // 更新用户积分
                    var updateSuccess = await UpdateUserPointsAsync(userId, newBalance);
                    if (!updateSuccess)
                    {
                        _logger.LogError("Failed to update points for user {UserId}", userId);
                        return new AddPointsResult { Success = false, Error = "Failed to update user points" };
                    }

                    // 添加到缓存
                    var userPoints = new UserPoints
                    {
                        UserId = userId,
                        Points = newBalance,
                        UpdatedAt = DateTime.UtcNow,
                        ExpiresAt = DateTime.UtcNow.Add(_cacheOptions.DefaultExpiry)
                    };

                    lock (_cacheLock)
                    {
                        _staticPointsCache[userId] = new WeakReference<UserPoints>(userPoints);
                    }

                    // 触发事件
                    OnPointsUpdated(new PointsUpdatedEventArgs
                    {
                        UserId = userId,
                        NewBalance = newBalance,
                        PointsAdded = pointsToAdd,
                        Reason = request.ActionType
                    });

                    _logger.LogInformation("Successfully added {Points} points to user {UserId}, new balance: {NewBalance}",
                        pointsToAdd, userId, newBalance);

                    return new AddPointsResult
                    {
                        Success = true,
                        NewBalance = newBalance,
                        ProcessedAt = DateTime.UtcNow
                    };
                });
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to add points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "An unexpected error occurred. Please try again later." };
            }
        }

        /// <summary>
        /// 批量添加积分
        /// </summary>
        public async Task<BatchAddPointsResult> BatchAddPointsAsync(List<PointsAssignment> assignments)
        {
            if (assignments == null)
                throw new ArgumentNullException(nameof(assignments));

            if (!assignments.Any())
            {
                return new BatchAddPointsResult
                {
                    Success = false,
                    Results = new List<AddPointsResult>
                    {
                        new AddPointsResult { Success = false, Error = "No assignments provided" }
                    }
                };
            }

            var results = new List<AddPointsResult>();
            var tasks = new List<Task>();

            // 使用SemaphoreSlim限制并发度
            foreach (var assignment in assignments)
            {
                if (assignment == null)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Assignment cannot be null"
                    });
                    continue;
                }

                if (string.IsNullOrEmpty(assignment.UserId))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "UserId cannot be null or empty in assignment"
                    });
                    continue;
                }

                if (assignment.Request == null)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Request cannot be null in assignment"
                    });
                    continue;
                }

                if (string.IsNullOrEmpty(assignment.Request.ActionType))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "ActionType cannot be null or empty in assignment request"
                    });
                    continue;
                }

                if (assignment.Request.Amount <= 0)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Amount must be greater than 0 in assignment request"
                    });
                    continue;
                }

                var localAssignment = assignment; // 避免闭包捕获问题
                tasks.Add(Task.Run(async () =>
                {
                    await _batchSemaphore.WaitAsync();
                    try
                    {
                        var result = await AddPointsAsync(localAssignment.UserId, localAssignment.Request);
                        lock (results)
                        {
                            results.Add(result);
                        }
                    }
                    finally
                    {
                        _batchSemaphore.Release();
                    }
                }));
            }

            await Task.WhenAll(tasks);

            return new BatchAddPointsResult
            {
                Success = results.All(r => r.Success),
                Results = results
            };
        }

        /// <summary>
        /// 获取用户积分
        /// </summary>
        public async Task<UserPoints?> GetUserPointsAsync(string userId)
        {
            if (string.IsNullOrEmpty(userId))
            {
                throw new ArgumentException("User ID cannot be null or empty", nameof(userId));
            }

            // 缓存可能包含过期数据
            UserPoints? cachedPoints = null;
            lock (_cacheLock)
            {
                if (_staticPointsCache.TryGetValue(userId, out var weakReference))
                {
                    if (weakReference.TryGetTarget(out cachedPoints))
                    {
                        // 检查是否过期
                        if (cachedPoints.ExpiresAt < DateTime.UtcNow)
                        {
                            _staticPointsCache.Remove(userId);
                            cachedPoints = null;
                        }
                        else
                        {
                            Interlocked.Increment(ref _cacheHits);
                        }
                    }
                    else
                    {
                        // 弱引用已被回收，从缓存中移除
                        _staticPointsCache.Remove(userId);
                        Interlocked.Increment(ref _cacheMisses);
                    }
                }
                else
                {
                    Interlocked.Increment(ref _cacheMisses);
                }
            }

            if (cachedPoints != null)
            {
                return cachedPoints;
            }

            // 从数据库获取
            var user = await _userRepository.GetUserAsync(userId);
            if (user == null)
            {
                return null;
            }

            var points = new UserPoints
            {
                UserId = userId,
                Points = user.CurrentPoints,
                UpdatedAt = DateTime.UtcNow,
                ExpiresAt = DateTime.UtcNow.Add(_cacheOptions.DefaultExpiry)
            };

            lock (_cacheLock)
            {
                // 检查缓存大小，防止无限增长
                if (_staticPointsCache.Count >= _cacheOptions.MaxCacheSize)
                {
                    // 找到最旧的条目（按更新时间）
                    var oldestEntry = _staticPointsCache
                        .Where(kv => kv.Value.TryGetTarget(out var p))
                        .OrderBy(kv => kv.Value.TryGetTarget(out var p) ? p.UpdatedAt : DateTime.MaxValue)
                        .FirstOrDefault();

                    if (oldestEntry.Key != null)
                    {
                        _staticPointsCache.Remove(oldestEntry.Key);
                    }
                }
                _staticPointsCache[userId] = new WeakReference<UserPoints>(points);
            }

            return points;
        }

        private async Task<bool> UpdateUserPointsAsync(string userId, int newBalance)
        {
            // 数据库操作异常处理
            try
            {
                return await _userRepository.UpdateUserPointsAsync(userId, newBalance);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to update points for user {UserId}", userId);
                throw new RepositoryException($"Failed to update user points for {userId}", ex, userId);
            }
        }

        private void OnRewardGranted(object? sender, RewardEventArgs e)
        {
            // 事件处理中的空指针
            if (e == null || string.IsNullOrEmpty(e.UserId))
            {
                _logger.LogWarning("Invalid reward event received");
                return;
            }

            try
            {
                lock (_cacheLock)
                {
                    if (_staticPointsCache.TryGetValue(e.UserId, out var weakReference))
                    {
                        if (weakReference.TryGetTarget(out var points))
                        {
                            points.Points += e.RewardPoints;
                            points.UpdatedAt = DateTime.UtcNow;
                            points.ExpiresAt = DateTime.UtcNow.Add(_cacheOptions.DefaultExpiry);

                            _logger.LogInformation("Updated cached points for user {UserId} after reward", e.UserId);
                        }
                        else
                        {
                            // 弱引用已被回收，从缓存中移除
                            _staticPointsCache.Remove(e.UserId);
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing reward event for user {UserId}", e.UserId);
            }
        }

        private void CleanupExpiredPoints(object? state)
        {
            try
            {
                var now = DateTime.UtcNow;
                var entriesToRemove = new List<string>();

                lock (_cacheLock)
                {
                    foreach (var entry in _staticPointsCache)
                    {
                        if (entry.Value.TryGetTarget(out var points))
                        {
                            if (points.ExpiresAt < now)
                            {
                                entriesToRemove.Add(entry.Key);
                            }
                        }
                        else
                        {
                            // 弱引用已被回收，也需要移除
                            entriesToRemove.Add(entry.Key);
                        }
                    }

                    foreach (var key in entriesToRemove)
                    {
                        _staticPointsCache.Remove(key);
                    }
                }

                if (entriesToRemove.Count > 0)
                {
                    _logger.LogInformation("Cleaned up {Count} cache entries (expired or recycled)", entriesToRemove.Count);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during cache cleanup");
            }
        }

        protected virtual void OnPointsUpdated(PointsUpdatedEventArgs e)
        {
            try
            {
                lock (_eventLock)
                {
                    // 清理已被垃圾回收的订阅者
                    var deadSubscribers = _pointsUpdatedSubscribers
                        .Where(kv => !kv.Value.TryGetTarget(out _))
                        .Select(kv => kv.Key)
                        .ToList();

                    foreach (var deadSubscriber in deadSubscribers)
                    {
                        _pointsUpdatedSubscribers.Remove(deadSubscriber);
                    }

                    // 触发事件
                    foreach (var kv in _pointsUpdatedSubscribers)
                    {
                        if (kv.Value.TryGetTarget(out var handler))
                        {
                            (handler as EventHandler<PointsUpdatedEventArgs>)?.Invoke(this, e);
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in PointsUpdated event handler");
            }
        }

        protected virtual void OnPointsExpired(PointsExpiredEventArgs e)
        {
            try
            {
                lock (_eventLock)
                {
                    // 清理已被垃圾回收的订阅者
                    var deadSubscribers = _pointsExpiredSubscribers
                        .Where(kv => !kv.Value.TryGetTarget(out _))
                        .Select(kv => kv.Key)
                        .ToList();

                    foreach (var deadSubscriber in deadSubscribers)
                    {
                        _pointsExpiredSubscribers.Remove(deadSubscriber);
                    }

                    // 触发事件
                    foreach (var kv in _pointsExpiredSubscribers)
                    {
                        if (kv.Value.TryGetTarget(out var handler))
                        {
                            (handler as EventHandler<PointsExpiredEventArgs>)?.Invoke(this, e);
                        }
                    }
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in PointsExpired event handler");
            }
        }

        /// <summary>
        /// 需要正确实现Dispose
        /// </summary>
        public void Dispose()
        {
            Dispose(true);
            GC.SuppressFinalize(this);
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                if (disposing)
                {
                    // 取消订阅事件
                    _rewardService.RewardGranted -= OnRewardGranted;

                    // 清理事件订阅者
                    lock (_eventLock)
                    {
                        _pointsUpdatedSubscribers.Clear();
                        _pointsExpiredSubscribers.Clear();
                    }

                    // 释放定时器
                    _cleanupTimer?.Dispose();

                    // 释放信号量
                    _batchSemaphore.Dispose();
                }

                _disposed = true;
            }
        }

        /// <summary>
        /// 获取缓存统计信息（用于测试）
        /// </summary>
        public static (int Hits, int Misses, int Size) GetCacheStatistics()
        {
            lock (_cacheLock)
            {
                return (_cacheHits, _cacheMisses, _staticPointsCache.Count);
            }
        }

        /// <summary>
        /// 清理缓存（用于测试）
        /// </summary>
        public static void ClearCache()
        {
            lock (_cacheLock)
            {
                _staticPointsCache.Clear();
                _cacheHits = 0;
                _cacheMisses = 0;
            }
        }

        /// <summary>
        /// 取消所有事件订阅（用于测试）
        /// </summary>
        public void UnsubscribeAllEvents()
        {
            lock (_eventLock)
            {
                _pointsUpdatedSubscribers.Clear();
                _pointsExpiredSubscribers.Clear();
            }
        }
    }
}