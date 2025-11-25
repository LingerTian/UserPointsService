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

        // 静态缓存，但跟踪每个实例的条目以避免内存泄漏
        private static readonly Dictionary<string, (Guid serviceId, UserPoints points)> _pointsCache = new Dictionary<string, (Guid, UserPoints)>();
        private static readonly object _cacheLock = new object();
        private static int _cacheHits = 0;
        private static int _cacheMisses = 0;
        private readonly Guid _serviceId = Guid.NewGuid();

        // 事件订阅，可能内存泄漏
        public event EventHandler<PointsUpdatedEventArgs>? PointsUpdated;
        public event EventHandler<PointsExpiredEventArgs>? PointsExpired;

        private bool _disposed = false;
        private readonly Timer? _cleanupTimer;
        private AsyncRetryPolicy? _retryPolicy;
        private AsyncRetryPolicy? _batchRetryPolicy;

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

            // 配置重试策略（使用静态方法避免捕获this引用）
            _retryPolicy = Policy
                .Handle<HttpRequestException>(ex => ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
                .WaitAndRetryAsync(3, 
                    retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)),
                    LogRetryWarning);

            // 配置批量操作重试策略（使用静态方法避免捕获this引用）
            _batchRetryPolicy = Policy
                .Handle<RepositoryException>()
                .WaitAndRetryAsync(2, retryAttempt => TimeSpan.FromSeconds(retryAttempt),
                    LogRetryWarning);
        }

        private static void LogRetryWarning(Exception ex, TimeSpan timespan, int retryCount, Context context)
        {
            // Static method to avoid capturing 'this' reference
            Console.WriteLine($"Retry {retryCount} after {timespan.TotalSeconds}s: {ex.Message}");
        }

        /// <summary>
        /// 为用户添加积分 - 包含多个运行时异常问题
        /// </summary>
        public async Task<AddPointsResult> AddPointsAsync(string userId, PointsRequest request)
        {
            if (userId == null)
                throw new ArgumentNullException(nameof(userId));
            if (string.IsNullOrWhiteSpace(userId))
                throw new ArgumentException("UserId cannot be empty or whitespace", nameof(userId));

            if (request == null)
                throw new ArgumentNullException(nameof(request));

            if (string.IsNullOrEmpty(request.ActionType))
                throw new ArgumentException("ActionType cannot be null or empty", nameof(request));

            if (request.Amount < 0)
                throw new ArgumentException("Amount cannot be negative", nameof(request));

            try
            {
                _logger.LogInformation("Adding points for user {UserId}, action: {ActionType}",
                    userId, request.ActionType);

                // 外部服务调用 - 网络超时和重试
                var user = await _retryPolicy!.ExecuteAsync(async () => await _userRepository.GetUserAsync(userId));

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
                var pointsToAdd = await _retryPolicy.ExecuteAsync(async () => await _pointsCalculator.CalculatePointsAsync(request));

                if (pointsToAdd <= 0)
                {
                    _logger.LogWarning("Invalid points calculated: {Points} for user {UserId}", pointsToAdd, userId);
                    return new AddPointsResult { Success = false, Error = "Invalid points amount" };
                }

                var newBalance = user.CurrentPoints + pointsToAdd;

                // 更新用户积分
                var updateSuccess = await _retryPolicy.ExecuteAsync(async () => await UpdateUserPointsAsync(userId, newBalance));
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
                    _pointsCache[userId] = (_serviceId, userPoints);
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
            }
            catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
            {
                _logger.LogWarning(ex, "Timeout while adding points for user {UserId} after retries", userId);
                return new AddPointsResult { Success = false, Error = "Service timeout, please try again later" };
            }
            catch (RepositoryException ex)
            {
                _logger.LogError(ex, "Failed to add points for user {UserId}", userId);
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
            if (assignments == null || !assignments.Any())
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

            // 限制并发数为5，防止数据库连接池耗尽
            var semaphore = new SemaphoreSlim(5);

            foreach (var assignment in assignments)
            {
                if (assignment?.Request == null || string.IsNullOrEmpty(assignment.UserId))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment"
                    });
                    continue;
                }

                try
                {
                    await semaphore.WaitAsync();
                    var result = await _batchRetryPolicy!.ExecuteAsync(async () => await AddPointsAsync(assignment.UserId, assignment.Request));
                    results.Add(result);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error processing batch assignment for user {UserId}", assignment.UserId);
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Batch processing error"
                    });
                }
                finally
                {
                    semaphore.Release();
                }
            }

            return new BatchAddPointsResult
            {
                Success = results.All(r => r.Success) && results.Any(),
                Results = results
            };
        }

        /// <summary>
        /// 获取用户积分 - 缓存问题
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
                if (_pointsCache.TryGetValue(userId, out var cacheEntry))
                {
                    cachedPoints = cacheEntry.points;
                    // 检查是否过期
                    if (cachedPoints?.ExpiresAt.HasValue == true && cachedPoints.ExpiresAt.Value < DateTime.UtcNow)
                    {
                        _pointsCache.Remove(userId);
                        cachedPoints = null;
                    }
                    else
                    {
                        Interlocked.Increment(ref _cacheHits);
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

            // 从数据库获取 - 增加重试机制
            var user = await _retryPolicy!.ExecuteAsync(async () => await _userRepository.GetUserAsync(userId));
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
                if (_pointsCache.Count >= _cacheOptions.MaxCacheSize)
                {
                    var oldestKey = _pointsCache.OrderBy(x => x.Value.points.UpdatedAt).First().Key;
                    _pointsCache.Remove(oldestKey);
                }
                _pointsCache[userId] = (_serviceId, points);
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
                    if (_pointsCache.TryGetValue(e.UserId, out var cacheEntry))
                    {
                        var points = cacheEntry.points;
                        points.Points += e.RewardPoints;
                        points.UpdatedAt = DateTime.UtcNow;
                        points.ExpiresAt = DateTime.UtcNow.Add(_cacheOptions.DefaultExpiry);

                        // 更新缓存条目
                        _pointsCache[e.UserId] = (cacheEntry.serviceId, points);

                        _logger.LogInformation("Updated cached points for user {UserId} after reward", e.UserId);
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
                var expiredEntries = new List<string>();

                lock (_cacheLock)
                {
                    foreach (var entry in _pointsCache)
                    {
                        if (entry.Value.points.ExpiresAt.HasValue && entry.Value.points.ExpiresAt.Value < now)
                        {
                            expiredEntries.Add(entry.Key);
                        }
                    }

                    foreach (var key in expiredEntries)
                    {
                        _pointsCache.Remove(key);
                    }

                    // 防止缓存无限增长，当超过最大缓存大小的150%时清理最旧的条目
                    if (_pointsCache.Count > _cacheOptions.MaxCacheSize * 1.5)
                    {
                        var oldestEntries = _pointsCache
                            .OrderBy(x => x.Value.points.UpdatedAt)
                            .Take(_pointsCache.Count - _cacheOptions.MaxCacheSize)
                            .Select(x => x.Key)
                            .ToList();

                        foreach (var key in oldestEntries)
                        {
                            _pointsCache.Remove(key);
                        }

                        _logger.LogInformation("Cleaned up {Count} oldest cache entries to reduce cache size", oldestEntries.Count);
                    }
                }

                if (expiredEntries.Count > 0)
                {
                    _logger.LogInformation("Cleaned up {Count} expired cache entries", expiredEntries.Count);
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
                PointsUpdated?.Invoke(this, e);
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
                PointsExpired?.Invoke(this, e);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error in PointsExpired event handler");
            }
        }

        /// <summary>
        /// 清理资源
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

                    // 清理事件
                    PointsUpdated = null;
                    PointsExpired = null;

                    // 清理当前服务实例的缓存条目
                    lock (_cacheLock)
                    {
                        var keysToRemove = _pointsCache
                            .Where(kv => kv.Value.serviceId == _serviceId)
                            .Select(kv => kv.Key)
                            .ToList();

                        foreach (var key in keysToRemove)
                        {
                            _pointsCache.Remove(key);
                        }
                    }

                    // 清理重试策略（修复内存泄漏）
                    _retryPolicy = null;
                    _batchRetryPolicy = null;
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
                return (_cacheHits, _cacheMisses, _pointsCache.Count);
            }
        }

        /// <summary>
        /// 清理缓存（用于测试）
        /// </summary>
        public static void ClearCache()
        {
            lock (_cacheLock)
            {
                _pointsCache.Clear();
                _cacheHits = 0;
                _cacheMisses = 0;
            }
        }
    }
}