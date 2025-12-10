using System.Text.Json;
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
            private const int MaxRetryAttempts = 3;
            private const int RetryDelayMilliseconds = 1000;

            // 静态缓存，可能内存泄漏
            private static readonly Dictionary<string, UserPoints> _staticPointsCache = new Dictionary<string, UserPoints>();
            private static readonly object _cacheLock = new object();
            private static int _cacheHits = 0;
            private static int _cacheMisses = 0;
            
            // 用户操作互斥锁，防止同一用户的并发操作冲突
            private static readonly Dictionary<string, SemaphoreSlim> _userLocks = new Dictionary<string, SemaphoreSlim>();
            private static readonly object _userLocksLock = new object();

            // 事件订阅，可能内存泄漏
            public event EventHandler<PointsUpdatedEventArgs>? PointsUpdated;
            public event EventHandler<PointsExpiredEventArgs>? PointsExpired;

            private bool _disposed = false;
            private readonly Timer? _cleanupTimer;
            
            /// <summary>
            /// 通用重试机制
            /// </summary>
            private async Task<T> ExecuteWithRetryAsync<T>(Func<Task<T>> operation, string operationName, string userId)
            {
                for (int attempt = 1; attempt <= MaxRetryAttempts; attempt++)
                {
                    try
                    {
                        return await operation();
                    }
                    catch (HttpRequestException ex) when (ex.Message.Contains("timeout", StringComparison.OrdinalIgnoreCase) || ex.StatusCode == System.Net.HttpStatusCode.ServiceUnavailable)
                    {
                        if (attempt == MaxRetryAttempts)
                        {
                            _logger.LogError(ex, "Max retry attempts reached for {OperationName} for user {UserId}", operationName, userId);
                            throw;
                        }
                        
                        _logger.LogWarning(ex, "Attempt {Attempt} failed for {OperationName} for user {UserId}, retrying...", attempt, operationName, userId);
                        await Task.Delay(RetryDelayMilliseconds * attempt);
                    }
                    catch (Exception ex) when (ex is IOException || ex is TaskCanceledException)
                    {
                        if (attempt == MaxRetryAttempts)
                        {
                            _logger.LogError(ex, "Max retry attempts reached for {OperationName} for user {UserId}", operationName, userId);
                            throw;
                        }
                        
                        _logger.LogWarning(ex, "Attempt {Attempt} failed for {OperationName} for user {UserId}, retrying...", attempt, operationName, userId);
                        await Task.Delay(RetryDelayMilliseconds * attempt);
                    }
                }
                
                throw new InvalidOperationException("Retry logic failed to execute operation");
            }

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
            
            if (request.Amount <= 0)
                throw new ArgumentOutOfRangeException(nameof(request.Amount), "Points amount must be greater than 0");

            try
            {
                _logger.LogInformation("Adding points for user {UserId}, action: {ActionType}, amount: {Amount}",
                    userId, request.ActionType, request.Amount);

                // 外部服务调用 - 带重试机制
                var user = await ExecuteWithRetryAsync(() => _userRepository.GetUserAsync(userId), "GetUserAsync", userId);

                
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

                //异步操作中的异常处理 - 带重试机制
                var pointsToAdd = await ExecuteWithRetryAsync(() => _pointsCalculator.CalculatePointsAsync(request), "CalculatePointsAsync", userId);

                if (pointsToAdd <= 0)
                {
                    _logger.LogWarning("Invalid points calculated: {Points} for user {UserId} with action {ActionType}", pointsToAdd, userId, request.ActionType);
                    return new AddPointsResult { Success = false, Error = "Invalid points amount" };
                }

                var newBalance = user.CurrentPoints + pointsToAdd;

                // 检查积分上限
                if (newBalance > _cacheOptions.MaxPointsPerUser)
                {
                    _logger.LogWarning("User {UserId} points would exceed maximum limit: {NewBalance} > {MaxPoints}", userId, newBalance, _cacheOptions.MaxPointsPerUser);
                    return new AddPointsResult { Success = false, Error = "Points would exceed maximum limit" };
                }

                // 更新用户积分 - 带重试机制
                var updateSuccess = await ExecuteWithRetryAsync(() => UpdateUserPointsAsync(userId, newBalance), "UpdateUserPointsAsync", userId);
                if (!updateSuccess)
                {
                    _logger.LogError("Failed to update points for user {UserId}, new balance: {NewBalance}", userId, newBalance);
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
                    // 实现LRU缓存淘汰策略
                    while (_staticPointsCache.Count >= _cacheOptions.MaxCacheSize)
                    {
                        // 查找最久未使用的缓存条目
                        var oldestEntry = _staticPointsCache.OrderBy(x => x.Value.UpdatedAt).First();
                        _staticPointsCache.Remove(oldestEntry.Key);
                        _logger.LogDebug("Evicted oldest cache entry for user {UserId}", oldestEntry.Key);
                    }
                    
                    // 更新缓存条目
                    _staticPointsCache[userId] = userPoints;
                    _logger.LogDebug("Added user {UserId} points to cache, balance: {Balance}", userId, newBalance);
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
            catch (RepositoryException ex)
            {
                _logger.LogError(ex, "Repository error while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "Database error occurred" };
            }
            catch (HttpRequestException ex)
            {
                _logger.LogError(ex, "HTTP error while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "Service unavailable, please try again later" };
            }
            catch (TaskCanceledException ex)
            {
                _logger.LogWarning(ex, "Operation canceled while adding points for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = "Operation timed out" };
            }
            catch (ArgumentException ex)
            {
                _logger.LogWarning(ex, "Invalid argument for user {UserId}", userId);
                return new AddPointsResult { Success = false, Error = ex.Message };
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error adding points for user {UserId}", userId);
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
            var validAssignments = new List<PointsAssignment>();

            // 先验证所有输入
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
                
                if (string.IsNullOrWhiteSpace(assignment.UserId))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "User ID cannot be null or whitespace"
                    });
                    continue;
                }
                
                if (assignment.Request == null)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Points request cannot be null"
                    });
                    continue;
                }
                
                if (string.IsNullOrWhiteSpace(assignment.Request.ActionType))
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Action type cannot be null or whitespace"
                    });
                    continue;
                }
                
                if (assignment.Request.Amount <= 0)
                {
                    results.Add(new AddPointsResult
                    {
                        Success = false,
                        Error = "Points amount must be greater than 0"
                    });
                    continue;
                }

                validAssignments.Add(assignment);
            }

            // 并发控制：限制并行任务数量为10，防止过载
            var semaphore = new SemaphoreSlim(10);
            var tasks = new List<Task<AddPointsResult>>();

            foreach (var assignment in validAssignments)
            {
                tasks.Add(ProcessAssignmentWithSemaphoreAsync(assignment, semaphore));
            }

            var completedTasks = await Task.WhenAll(tasks);
            results.AddRange(completedTasks);

            return new BatchAddPointsResult
            {
                Success = results.All(r => r.Success),
                Results = results
            };
        }
        
        /// <summary>
        /// 使用信号量控制并发处理任务
        /// </summary>
        private async Task<AddPointsResult> ProcessAssignmentWithSemaphoreAsync(PointsAssignment assignment, SemaphoreSlim semaphore)
        {
            await semaphore.WaitAsync();
            try
            {
                // 获取用户专属锁，防止同一用户的并发操作
                SemaphoreSlim userLock;
                lock (_userLocksLock)
                {
                    if (!_userLocks.TryGetValue(assignment.UserId, out userLock))
                    {
                        userLock = new SemaphoreSlim(1, 1);
                        _userLocks[assignment.UserId] = userLock;
                    }
                }
                
                try
                {
                    await userLock.WaitAsync();
                    return await AddPointsAsync(assignment.UserId, assignment.Request);
                }
                finally
                {
                    userLock.Release();
                }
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
            if (string.IsNullOrEmpty(userId))
            {
                throw new ArgumentException("User ID cannot be null or empty", nameof(userId));
            }

            // 缓存可能包含过期数据
            UserPoints? cachedPoints = null;
            lock (_cacheLock)
            {
                if (_staticPointsCache.TryGetValue(userId, out cachedPoints))
                {
                    // 检查是否过期
                    if (cachedPoints?.ExpiresAt < DateTime.UtcNow)
                    {
                        _staticPointsCache.Remove(userId);
                        cachedPoints = null;
                        Interlocked.Increment(ref _cacheMisses);
                    }
                    else
                    {
                        // 更新访问时间，用于LRU缓存淘汰
                        cachedPoints.UpdatedAt = DateTime.UtcNow;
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
                // 实现LRU缓存淘汰策略
                while (_staticPointsCache.Count >= _cacheOptions.MaxCacheSize)
                {
                    // 查找最久未使用的缓存条目
                    var oldestEntry = _staticPointsCache.OrderBy(x => x.Value.UpdatedAt).First();
                    _staticPointsCache.Remove(oldestEntry.Key);
                    _logger.LogDebug("Evicted oldest cache entry for user {UserId}", oldestEntry.Key);
                }
                
                // 更新缓存条目
                    _staticPointsCache[userId] = userPoints;
                    _logger.LogDebug("Added user {UserId} points to cache, balance: {Balance}", userId, newBalance);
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
                    if (_staticPointsCache.TryGetValue(e.UserId, out var points))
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
                    foreach (var entry in _staticPointsCache)
                    {
                        if (entry.Value.ExpiresAt < now)
                        {
                            expiredEntries.Add(entry.Key);
                        }
                    }

                    foreach (var key in expiredEntries)
                    {
                        _staticPointsCache.Remove(key);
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
                
                // 清理事件订阅者
                PointsUpdated = null;
                PointsExpired = null;
                
                // 清理用户互斥锁
                lock (_userLocksLock)
                {
                    foreach (var lockObj in _userLocks.Values)
                    {
                        lockObj.Dispose();
                    }
                    _userLocks.Clear();
                }
                }
                
                // 清理当前实例相关的缓存条目（使用实例级清理，不清理所有静态缓存）
                // 静态缓存会通过定时清理和LRU机制自动管理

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
    }
}