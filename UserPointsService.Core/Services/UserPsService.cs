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

        // 使用弱引用字典解决内存泄漏问题
        private static readonly Dictionary<string, WeakReference<UserPoints>> _staticPointsCache = new Dictionary<string, WeakReference<UserPoints>>();
        private static readonly object _cacheLock = new object();
        private static int _cacheHits = 0;
        private static int _cacheMisses = 0;

        // 使用弱引用字典来管理事件订阅，避免内存泄漏
        private readonly Dictionary<Delegate, WeakReference<Delegate>> _pointsUpdatedSubscribers = new Dictionary<Delegate, WeakReference<Delegate>>();
        private readonly Dictionary<Delegate, WeakReference<Delegate>> _pointsExpiredSubscribers = new Dictionary<Delegate, WeakReference<Delegate>>();
        private readonly object _eventLock = new object();

        /// <summary>
        /// 积分更新事件
        /// </summary>
        public event EventHandler<PointsUpdatedEventArgs>? PointsUpdated
        {
            add
            {
                lock (_eventLock)
                {
                    _pointsUpdatedSubscribers[value] = new WeakReference<Delegate>(value);
                }
            }
            remove
            {
                lock (_eventLock)
                {
                    _pointsUpdatedSubscribers.Remove(value);
                }
            }
        }

        /// <summary>
        /// 积分过期事件
        /// </summary>
        public event EventHandler<PointsExpiredEventArgs>? PointsExpired
        {
            add
            {
                lock (_eventLock)
                {
                    _pointsExpiredSubscribers[value] = new WeakReference<Delegate>(value);
                }
            }
            remove
            {
                lock (_eventLock)
                {
                    _pointsExpiredSubscribers.Remove(value);
                }
            }
        }

        private bool _disposed = false;
        private readonly Timer? _cleanupTimer;
        // 重试策略
        private readonly AsyncRetryPolicy _retryPolicy;
        // 并发控制，限制批量操作中的并发数
        private readonly SemaphoreSlim _concurrencySemaphore = new SemaphoreSlim(10); // 默认限制10个并发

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
                .WaitAndRetryAsync(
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
                }, new Context());
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "Request timeout when adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "Request timeout, please try again later" };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to add points for user {UserId} after all retries", userId);
                return new AddPointsResult { Success = false, Error = "Service unavailable, please try again later" };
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

            // 使用并发控制限制并发数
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
                        Error = "Assignment UserId cannot be null or empty"
                    });
                    continue;
                }

                if (assignment.Request == null)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Assignment Request cannot be null"
                    });
                    continue;
                }

                if (string.IsNullOrEmpty(assignment.Request.ActionType))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Assignment Request ActionType cannot be null or empty"
                    });
                    continue;
                }

                // 捕获当前循环变量
                var currentAssignment = assignment;
                tasks.Add(Task.Run(async () =>
                {
                    await _concurrencySemaphore.WaitAsync();
                    try
                    {
                        var result = await AddPointsAsync(currentAssignment.UserId, currentAssignment.Request);
                        lock (results)
                        {
                            results.Add(result);
                        }
                    }
                    finally
                    {
                        _concurrencySemaphore.Release();
                    }
                }));
            }

            // 等待所有任务完成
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
                        cachedPoints = null;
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
                // 清理已回收的弱引用
                var keysToRemove = _staticPointsCache
                    .Where(kv => !kv.Value.TryGetTarget(out _))
                    .Select(kv => kv.Key)
                    .ToList();

                foreach (var key in keysToRemove)
                {
                    _staticPointsCache.Remove(key);
                }

                // 检查缓存大小，防止无限增长
                if (_staticPointsCache.Count >= _cacheOptions.MaxCacheSize)
                {
                    // 找到最早更新的条目
                    var oldestEntry = _staticPointsCache
                        .Where(kv => kv.Value.TryGetTarget(out var target))
                        .OrderBy(kv => kv.Value.TryGetTarget(out var target) ? target.UpdatedAt : DateTime.MaxValue)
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

        /// <summary>
        /// 取消订阅所有事件（用于测试和外部调用者）
        /// </summary>
        public void UnsubscribeAllEvents()
        {
            lock (_eventLock)
            {
                _pointsUpdatedSubscribers.Clear();
                _pointsExpiredSubscribers.Clear();
            }
        }

        protected virtual void Dispose(bool disposing)
        {
            if (!_disposed)
            {
                if (disposing)
                {
                    // 取消订阅事件，防止内存泄漏
                    _rewardService.RewardGranted -= OnRewardGranted;

                    // 释放定时器
                    _cleanupTimer?.Dispose();

                    // 释放并发控制信号量
                    _concurrencySemaphore.Dispose();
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
                // 清理已回收的弱引用并计算实际有效缓存大小
                var validEntries = _staticPointsCache
                    .Count(kv => kv.Value.TryGetTarget(out _));

                return (_cacheHits, _cacheMisses, validEntries);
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
    }
}