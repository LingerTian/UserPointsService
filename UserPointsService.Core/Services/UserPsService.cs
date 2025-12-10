using System.Collections.Concurrent;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Polly;
using Polly.Retry;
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
        private readonly AsyncRetryPolicy _retryPolicy;

        // 使用ConcurrentDictionary替代普通Dictionary解决线程安全问题
        private static readonly ConcurrentDictionary<string, WeakReference<UserPoints>> _staticPointsCache = new ConcurrentDictionary<string, WeakReference<UserPoints>>();
        private static int _cacheHits = 0;
        private static int _cacheMisses = 0;

        // 事件订阅，可能内存泄漏
        public event EventHandler<PointsUpdatedEventArgs>? PointsUpdated;
        public event EventHandler<PointsExpiredEventArgs>? PointsExpired;

        private bool _disposed = false;
        private readonly Timer? _cleanupTimer;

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

            // 配置重试策略：最多重试3次，每次间隔1秒，处理HttpRequestException和超时
            _retryPolicy = Policy
                .Handle<HttpRequestException>(ex => ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
                .Or<TimeoutException>()
                .WaitAndRetryAsync(
                    retryCount: 3,
                    sleepDurationProvider: retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)),
                    onRetry: (exception, timespan, retryAttempt, context) =>
                    {
                        _logger.LogWarning(exception, "Retry {RetryAttempt} failed for operation {Operation}, next retry in {Timespan}",
                            retryAttempt, context.OperationKey, timespan);
                    });

            // 事件订阅
            _rewardService.RewardGranted += OnRewardGranted;

            // 设置定时清理任务
            _cleanupTimer = new Timer(CleanupExpiredPoints, null,
                TimeSpan.Zero, _cacheOptions.CleanupInterval);
        }

        /// <summary>
        /// 为用户添加积分 - 包含多个运行时异常问题
        /// </summary>
        public async Task<AddPointsResult> AddPointsAsync(string userId, PointsRequest request)
        {
            if (string.IsNullOrWhiteSpace(userId))
                throw new ArgumentNullException(nameof(userId), "User ID cannot be null or whitespace");

            if (request == null)
                throw new ArgumentNullException(nameof(request));

            if (string.IsNullOrWhiteSpace(request.ActionType))
                throw new ArgumentException("Action type cannot be null or whitespace", nameof(request.ActionType));

            if (request.Quantity <= 0)
                throw new ArgumentOutOfRangeException(nameof(request.Quantity), "Quantity must be greater than 0");

            try
            {
                _logger.LogInformation("Adding points for user {UserId}, action: {ActionType}",
                    userId, request.ActionType);

                // 使用重试策略包装外部服务调用
                var user = await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    return await _userRepository.GetUserAsync(userId);
                }, new Context($"GetUserAsync:{userId}"));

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

                // 使用重试策略包装计算积分调用
                var pointsToAdd = await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    return await _pointsCalculator.CalculatePointsAsync(request);
                }, new Context($"CalculatePointsAsync:{userId}:{request.ActionType}"));

                if (pointsToAdd <= 0)
                {
                    _logger.LogWarning("Invalid points calculated: {Points} for user {UserId}", pointsToAdd, userId);
                    return new AddPointsResult { Success = false, Error = "Invalid points amount" };
                }

                var newBalance = user.CurrentPoints + pointsToAdd;

                // 更新用户积分
                var updateSuccess = await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    return await UpdateUserPointsAsync(userId, newBalance);
                }, new Context($"UpdateUserPointsAsync:{userId}"));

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

                // 使用ConcurrentDictionary的内置线程安全方法
                if (_staticPointsCache.Count >= _cacheOptions.MaxCacheSize)
                {
                    // 清理最旧的缓存项
                    var oldestKey = _staticPointsCache
                        .Where(x => x.Value.TryGetTarget(out var points))
                        .OrderBy(x => x.Value.TryGetTarget(out var points) ? points.UpdatedAt : DateTime.MaxValue)
                        .First().Key;
                    _staticPointsCache.TryRemove(oldestKey, out _);
                }
                _staticPointsCache[userId] = new WeakReference<UserPoints>(userPoints);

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
            }
            catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
            {
                _logger.LogError(ex, "All retry attempts failed due to timeout while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "Service timeout after multiple attempts, please try again later" };
            }
            catch (RepositoryException ex)
            {
                _logger.LogError(ex, "Repository error while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = ex.Message };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "An unexpected error occurred" };
            }
        }

        /// <summary>
        /// 批量添加积分 - 并发问题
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
            var tasks = new List<Task<AddPointsResult>>();

            // 限制并发数，防止过载
            var semaphore = new SemaphoreSlim(_cacheOptions.MaxConcurrentOperations);

            foreach (var assignment in assignments)
            {
                if (assignment?.Request == null || string.IsNullOrWhiteSpace(assignment.UserId))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment"
                    });
                    continue;
                }

                // 使用信号量控制并发
                tasks.Add(ProcessAssignmentAsync(assignment, semaphore));
            }

            var completedTasks = await Task.WhenAll(tasks);
            results.AddRange(completedTasks);

            semaphore.Dispose();

            return new BatchAddPointsResult
            {
                Success = results.All(r => r.Success),
                Results = results
            };
        }

        private async Task<AddPointsResult> ProcessAssignmentAsync(PointsAssignment assignment, SemaphoreSlim semaphore)
        {
            await semaphore.WaitAsync();
            try
            {
                return await AddPointsAsync(assignment.UserId, assignment.Request);
            }
            finally
            {
                semaphore.Release();
            }
        }

        /// <summary>
        /// 获取用户积分 - 缓存问题
        /// </summary>
        public async Task<UserPoints?> GetUserPointsAsync(string userId)
        {
            if (string.IsNullOrWhiteSpace(userId))
            {
                throw new ArgumentException("User ID cannot be null or whitespace", nameof(userId));
            }

            // 使用ConcurrentDictionary的内置线程安全方法
            UserPoints? cachedPoints = null;
            if (_staticPointsCache.TryGetValue(userId, out var weakRef))
            {
                if (weakRef.TryGetTarget(out cachedPoints))
                {
                    // 检查是否过期
                    if (cachedPoints?.ExpiresAt < DateTime.UtcNow)
                    {
                        _staticPointsCache.TryRemove(userId, out _);
                        cachedPoints = null;
                    }
                    else
                    {
                        Interlocked.Increment(ref _cacheHits);
                    }
                }
                else
                {
                    // 目标已被回收，移除弱引用
                    _staticPointsCache.TryRemove(userId, out _);
                    Interlocked.Increment(ref _cacheMisses);
                }
            }
            else
            {
                Interlocked.Increment(ref _cacheMisses);
            }

            if (cachedPoints != null)
            {
                return cachedPoints;
            }

            // 使用重试策略调用外部服务
            var user = await _retryPolicy.ExecuteAsync(async (context) =>
            {
                return await _userRepository.GetUserAsync(userId);
            }, new Context($"GetUserAsync:GetPoints:{userId}"));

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

            // 使用ConcurrentDictionary的内置线程安全方法
            if (_staticPointsCache.Count >= _cacheOptions.MaxCacheSize)
            {
                // 清理最旧的缓存项
                var oldestKey = _staticPointsCache
                    .Where(x => x.Value.TryGetTarget(out var points))
                    .OrderBy(x => x.Value.TryGetTarget(out var points) ? points.UpdatedAt : DateTime.MaxValue)
                    .First().Key;
                _staticPointsCache.TryRemove(oldestKey, out _);
            }
            _staticPointsCache[userId] = new WeakReference<UserPoints>(points);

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
            // 加强参数验证
            if (sender == null)
            {
                _logger.LogWarning("Reward event sender is null");
                return;
            }
            
            if (e == null)
            {
                _logger.LogWarning("Invalid reward event received: event args is null");
                return;
            }
            
            if (string.IsNullOrWhiteSpace(e.UserId))
            {
                _logger.LogWarning("Invalid reward event received: User ID is null or whitespace");
                return;
            }

            if (e.RewardPoints <= 0)
            {
                _logger.LogWarning("Invalid reward points: {Points} for user {UserId}", e.RewardPoints, e.UserId);
                return;
            }

            try
            {
                // 使用ConcurrentDictionary的内置线程安全方法
                if (_staticPointsCache.TryGetValue(e.UserId, out var weakRef))
                {
                    if (weakRef.TryGetTarget(out var points))
                    {
                        // 线程安全更新
                        var updatedPoints = new UserPoints
                        {
                            UserId = points.UserId,
                            Points = points.Points + e.RewardPoints,
                            UpdatedAt = DateTime.UtcNow,
                            ExpiresAt = DateTime.UtcNow.Add(_cacheOptions.DefaultExpiry)
                        };
                        _staticPointsCache[e.UserId] = new WeakReference<UserPoints>(updatedPoints);

                    _logger.LogInformation("Updated cached points for user {UserId} after reward", e.UserId);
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
                // 使用ConcurrentDictionary的内置线程安全方法进行批量清理
                var expiredKeys = _staticPointsCache
                    .Where(x => 
                        x.Value.TryGetTarget(out var points) && 
                        points.ExpiresAt < now)
                    .Select(x => x.Key)
                    .ToList();

                // 清理已被回收的弱引用
                var collectedKeys = _staticPointsCache
                    .Where(x => !x.Value.TryGetTarget(out _))
                    .Select(x => x.Key)
                    .ToList();

                int cleanedCount = 0;
                foreach (var key in expiredKeys.Concat(collectedKeys))
                {
                    if (_staticPointsCache.TryRemove(key, out _))
                    {
                        cleanedCount++;
                        _logger.LogDebug("Removed expired or collected cache entry for user {UserId}", key);
                    }
                }

                if (cleanedCount > 0)
                {
                    _logger.LogInformation("Cleaned up {Count} expired or collected cache entries", cleanedCount);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error during cache cleanup");
            }
        }

        protected virtual void OnPointsUpdated(PointsUpdatedEventArgs e)
        {
            if (e == null)
            {
                _logger.LogWarning("Attempted to raise PointsUpdated event with null args");
                return;
            }

            try
            {
                PointsUpdated?.Invoke(this, e);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in PointsUpdated event handler");
            }
        }

        protected virtual void OnPointsExpired(PointsExpiredEventArgs e)
        {
            if (e == null)
            {
                _logger.LogWarning("Attempted to raise PointsExpired event with null args");
                return;
            }

            try
            {
                PointsExpired?.Invoke(this, e);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in PointsExpired event handler");
            }
        }

        /// <summary>
        /// 完善Dispose实现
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
                    // 清理事件订阅
                    _rewardService.RewardGranted -= OnRewardGranted;
                    
                    // 清理定时器
                    _cleanupTimer?.Dispose();
                    
                    // 清理所有事件处理程序
                    PointsUpdated = null;
                    PointsExpired = null;
                }
                
                // 清理缓存字典
                _staticPointsCache.Clear();
                
                // 重置缓存统计
                Interlocked.Exchange(ref _cacheHits, 0);
                Interlocked.Exchange(ref _cacheMisses, 0);

                _disposed = true;
            }
        }

        /// <summary>
        /// 获取缓存统计信息（用于测试）
        /// </summary>
        public static (long Hits, long Misses, int Size, double HitRatio) GetCacheStatistics()
        {
            int validEntries = _staticPointsCache.Count(x => x.Value.TryGetTarget(out _));
            long hits = Interlocked.Read(ref _cacheHits);
            long misses = Interlocked.Read(ref _cacheMisses);
            double hitRatio = hits + misses == 0 ? 0 : (double)hits / (hits + misses);
            return (hits, misses, validEntries, hitRatio);
        }

        /// <summary>
        /// 清理缓存（用于测试）
        /// </summary>
        public static void ClearCache()
        {
            _staticPointsCache.Clear();
            Interlocked.Exchange(ref _cacheHits, 0);
            Interlocked.Exchange(ref _cacheMisses, 0);
            _logger.LogInformation("Cleared all cache entries");
        }
    }
}