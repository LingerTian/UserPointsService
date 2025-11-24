using System.Text.Json;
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

        // 重试策略
        private readonly AsyncRetryPolicy _retryPolicy;

        // 缓存
        private static readonly Dictionary<string, UserPoints> _pointsCache = new Dictionary<string, UserPoints>();
        private static readonly object _cacheLock = new object();
        private static int _cacheHits = 0;
        private static int _cacheMisses = 0;

        // 事件订阅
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

            // 初始化重试策略
            _retryPolicy = Policy
                .Handle<HttpRequestException>(ex => ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
                .Or<Exception>(ex => ex is RepositoryException)
                .WaitAndRetryAsync(3, retryAttempt => TimeSpan.FromSeconds(Math.Pow(2, retryAttempt)),
                    (exception, timeSpan, retryCount, context) =>
                    {
                        _logger.LogWarning(exception, "Retry {RetryCount} for operation {OperationKey} after {TimeSpan}",
                            retryCount, context.OperationKey, timeSpan);
                    });

            // 事件订阅
            _rewardService.RewardGranted += OnRewardGranted;

            // 设置定时清理任务
            _cleanupTimer = new Timer(CleanupExpiredPoints, null,
                TimeSpan.Zero, _cacheOptions.CleanupInterval);
        }

        /// <summary>
        /// 为用户添加积分
        /// </summary>
        public async Task<AddPointsResult> AddPointsAsync(string userId, PointsRequest request)
        {
            if (string.IsNullOrEmpty(userId))
                throw new ArgumentException("User ID cannot be null or empty", nameof(userId));

            if (request == null)
                throw new ArgumentNullException(nameof(request));

            if (string.IsNullOrEmpty(request.ActionType))
                throw new ArgumentException("Action type cannot be null or empty", nameof(request.ActionType));

            if (request.Amount <= 0)
                throw new ArgumentException("Amount must be greater than zero", nameof(request.Amount));

            try
            {
                _logger.LogInformation("Adding points for user {UserId}, action: {ActionType}",
                    userId, request.ActionType);

                // 外部服务调用 - 添加重试机制
                var user = await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    return await _userRepository.GetUserAsync(userId);
                }, new Context("GetUserAsync"));

                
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

                // 积分计算 - 添加重试机制
                var pointsToAdd = await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    return await _pointsCalculator.CalculatePointsAsync(request);
                }, new Context("CalculatePointsAsync"));

                if (pointsToAdd <= 0)
                {
                    _logger.LogWarning("Invalid points calculated: {Points} for user {UserId}", pointsToAdd, userId);
                    return new AddPointsResult { Success = false, Error = "Invalid points amount" };
                }

                var newBalance = user.CurrentPoints + pointsToAdd;

                // 更新用户积分 - 添加重试机制
                var updateSuccess = await _retryPolicy.ExecuteAsync(async (context) =>
                {
                    return await UpdateUserPointsAsync(userId, newBalance);
                }, new Context("UpdateUserPointsAsync"));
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
                    // 检查缓存大小，防止无限增长
                    if (_pointsCache.Count >= _cacheOptions.MaxCacheSize)
                    {
                        var oldestKey = _pointsCache.OrderBy(x => x.Value.UpdatedAt).First().Key;
                        _pointsCache.Remove(oldestKey);
                    }
                    _pointsCache[userId] = userPoints;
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

                // 资源清理问题
                return new AddPointsResult
                {
                    Success = true,
                    NewBalance = newBalance,
                    ProcessedAt = DateTime.UtcNow
                };
            }
            catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase))
            {
                // 需要重试机制
                _logger.LogWarning(ex, "Timeout while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "Service timeout, please try again" };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to add points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = ex.Message };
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
            var tasks = new List<Task<AddPointsResult>>();

            // 并发控制 - 使用SemaphoreSlim限制并发数
            var semaphore = new SemaphoreSlim(10); // 限制并发数为10

            foreach (var assignment in assignments)
            {
                if (assignment == null)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment: assignment is null"
                    });
                    continue;
                }

                if (string.IsNullOrEmpty(assignment.UserId))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment: user ID is null or empty"
                    });
                    continue;
                }

                if (assignment.Request == null)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment: request is null"
                    });
                    continue;
                }

                if (string.IsNullOrEmpty(assignment.Request.ActionType))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment: action type is null or empty"
                    });
                    continue;
                }

                if (assignment.Request.Amount <= 0)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Invalid assignment: amount must be greater than zero"
                    });
                    continue;
                }

                tasks.Add(ProcessBatchAssignmentAsync(assignment, semaphore));
            }

            var completedTasks = await Task.WhenAll(tasks);
            results.AddRange(completedTasks);

            return new BatchAddPointsResult
            {
                Success = results.All(r => r.Success),
                Results = results
            };
        }

        private async Task<AddPointsResult> ProcessBatchAssignmentAsync(PointsAssignment assignment, SemaphoreSlim semaphore)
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
                if (_pointsCache.TryGetValue(userId, out cachedPoints))
                {
                    // 检查是否过期
                    if (cachedPoints?.ExpiresAt < DateTime.UtcNow)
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

            // 从数据库获取 - 添加重试机制
            var user = await _retryPolicy.ExecuteAsync(async (context) =>
            {
                return await _userRepository.GetUserAsync(userId);
            }, new Context("GetUserAsync"));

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
                    var oldestKey = _pointsCache.OrderBy(x => x.Value.UpdatedAt).First().Key;
                    _pointsCache.Remove(oldestKey);
                }
                _pointsCache[userId] = points;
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
                    if (_pointsCache.TryGetValue(e.UserId, out var points))
                    {
                        points.Points += e.RewardPoints;
                        points.UpdatedAt = DateTime.UtcNow;
                        points.ExpiresAt = DateTime.UtcNow.Add(_cacheOptions.DefaultExpiry);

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
                        if (entry.Value.ExpiresAt < now)
                        {
                            expiredEntries.Add(entry.Key);
                        }
                    }

                    foreach (var key in expiredEntries)
                    {
                        _pointsCache.Remove(key);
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
                    // 取消事件订阅
                    _rewardService.RewardGranted -= OnRewardGranted;

                    // 清理定时器
                    _cleanupTimer?.Dispose();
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