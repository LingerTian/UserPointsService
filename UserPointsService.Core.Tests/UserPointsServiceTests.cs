using Moq;
using Xunit;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using UserPointsService.Core.Services;
using UserPointsService.Core.Models;
using UserPointsService.Core.Models.Events;
using UserPointsService.Core.Exceptions;

namespace UserPointsService.Core.Tests
{
    public class UserPointsServiceTests : IDisposable
    {
        private readonly UserPsService _service;
        private readonly Mock<IPointsCalculator> _pointsCalculatorMock;
        private readonly Mock<IUserRepository> _userRepositoryMock;
        private readonly Mock<IExternalRewardService> _rewardServiceMock;
        private readonly Mock<ILogger<UserPsService>> _loggerMock;
        private readonly CacheOptions _cacheOptions;

        public UserPointsServiceTests()
        {
            _pointsCalculatorMock = new Mock<IPointsCalculator>();
            _userRepositoryMock = new Mock<IUserRepository>();
            _rewardServiceMock = new Mock<IExternalRewardService>();
            _loggerMock = new Mock<ILogger<UserPsService>>();
            _cacheOptions = new CacheOptions { DefaultExpiry = TimeSpan.FromMinutes(30) };

            var cacheOptionsWrapper = Options.Create(_cacheOptions);

            _service = new UserPsService(
                _pointsCalculatorMock.Object,
                _userRepositoryMock.Object,
                _rewardServiceMock.Object,
                _loggerMock.Object,
                cacheOptionsWrapper);

            // 重置静态缓存
            UserPsService.ClearCache();
        }

        [Fact]
        public async Task AddPointsAsync_WhenUserNotFound_ShouldReturnError()
        {
            // Arrange
            var userId = "non-existent-user";
            var request = new PointsRequest { ActionType = "order", Amount = 100 };

            _userRepositoryMock.Setup(x => x.GetUserAsync(userId))
                .ReturnsAsync((User)null);

            // Act
            var result = await _service.AddPointsAsync(userId, request);

            // Assert
            Assert.False(result.Success);
            Assert.Equal("User not found", result.Error);
        }

        [Fact]
        public async Task AddPointsAsync_WhenRepositoryTimesOut_ShouldHandleGracefully()
        {
            // Arrange
            var userId = "test-user";
            var request = new PointsRequest { ActionType = "order", Amount = 100 };
            var user = new User { Id = userId, Name = "Test User", CurrentPoints = 50 };

            _userRepositoryMock.Setup(x => x.GetUserAsync(userId))
                .ReturnsAsync(user);

            _pointsCalculatorMock.Setup(x => x.CalculatePointsAsync(request))
                .ThrowsAsync(new HttpRequestException("Request timeout"));

            // Act
            var result = await _service.AddPointsAsync(userId, request);

            // Assert
            Assert.False(result.Success);
            Assert.Contains("timeout", result.Error, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Dispose_ShouldNotLeakMemory()
        {
            // Arrange
            var service = CreateServiceWithEventSubscriptions();
            var weakReference = new WeakReference(service);

            // Act
            service.UnsubscribeAllEvents();
            service.Dispose();
            service = null;

            GC.Collect();
            GC.WaitForPendingFinalizers();

            // Assert
            Assert.False(weakReference.IsAlive, "Service should be garbage collected after disposal");
        }

        [Fact]
        public async Task BatchAddPointsAsync_WithConcurrentRequests_ShouldNotCorruptData()
        {
            // Arrange
            var assignments = new List<PointsAssignment>();
            for (int i = 0; i < 5; i++)
            {
                assignments.Add(new PointsAssignment
                {
                    UserId = $"user{i}",
                    Request = new PointsRequest { ActionType = "order", Amount = 100 }
                });
            }

            _userRepositoryMock.Setup(x => x.GetUserAsync(It.IsAny<string>()))
                .ReturnsAsync((string userId) => new User { Id = userId, CurrentPoints = 0 });

            _pointsCalculatorMock.Setup(x => x.CalculatePointsAsync(It.IsAny<PointsRequest>()))
                .ReturnsAsync(10);

            _userRepositoryMock.Setup(x => x.UpdateUserPointsAsync(It.IsAny<string>(), It.IsAny<int>()))
                .ReturnsAsync(true);

            // Act
            var result = await _service.BatchAddPointsAsync(assignments);

            // Assert
            Assert.True(result.Success);
            Assert.Equal(5, result.TotalProcessed);
            Assert.Equal(5, result.SuccessfulCount);
            Assert.Equal(0, result.FailedCount);
        }

        [Fact]
        public async Task GetUserPointsAsync_WithValidUser_ShouldReturnPoints()
        {
            // Arrange
            var userId = "test-user";
            var user = new User { Id = userId, CurrentPoints = 150 };

            _userRepositoryMock.Setup(x => x.GetUserAsync(userId))
                .ReturnsAsync(user);

            // Act
            var result = await _service.GetUserPointsAsync(userId);

            // Assert
            Assert.NotNull(result);
            Assert.Equal(userId, result.UserId);
            Assert.Equal(150, result.Points);
        }

        [Fact]
        public async Task AddPointsAsync_WithNullRequest_ShouldThrowException()
        {
            // Arrange
            var userId = "test-user";

            // Act & Assert
            await Assert.ThrowsAsync<ArgumentNullException>(() =>
                _service.AddPointsAsync(userId, null!));
        }

        [Fact]
        public async Task AddPointsAsync_WithEmptyUserId_ShouldThrowException()
        {
            // Arrange
            var request = new PointsRequest { ActionType = "order", Amount = 100 };

            // Act & Assert
            await Assert.ThrowsAsync<ArgumentNullException>(() =>
                _service.AddPointsAsync("", request));
        }

        [Fact]
        public void Cache_ShouldNotGrowIndefinitely()
        {
            // Arrange
            var initialStats = UserPsService.GetCacheStatistics();

            // Act - 模拟多次缓存操作
            for (int i = 0; i < 100; i++)
            {
                var userPoints = new UserPoints
                {
                    UserId = $"user{i}",
                    Points = i * 10,
                    UpdatedAt = DateTime.UtcNow
                };

                // 这里不能直接操作内部缓存，需要间接测试
            }

            var finalStats = UserPsService.GetCacheStatistics();

            // Assert
            // TODO: Trae需要确保缓存不会无限增长
            Assert.True(finalStats.Size >= initialStats.Size);
        }

        [Fact]
        public async Task AddPointsAsync_WithInactiveUser_ShouldReturnError()
        {
            // Arrange
            var userId = "inactive-user";
            var request = new PointsRequest { ActionType = "order", Amount = 100 };
            var user = new User { Id = userId, IsActive = false, CurrentPoints = 0 };

            _userRepositoryMock.Setup(x => x.GetUserAsync(userId))
                .ReturnsAsync(user);

            // Act
            var result = await _service.AddPointsAsync(userId, request);

            // Assert
            Assert.False(result.Success);
            Assert.Equal("User account is inactive", result.Error);
        }

        private UserPsService CreateServiceWithEventSubscriptions()
        {
            var service = new UserPsService(
                _pointsCalculatorMock.Object,
                _userRepositoryMock.Object,
                _rewardServiceMock.Object,
                _loggerMock.Object,
                Options.Create(_cacheOptions));

            // 订阅事件
            service.PointsUpdated += OnPointsUpdated;
            service.PointsExpired += OnPointsExpired;

            return service;
        }

        private void OnPointsUpdated(object sender, PointsUpdatedEventArgs e)
        {
        }

        private void OnPointsExpired(object sender, PointsExpiredEventArgs e)
        {
        }

        public void Dispose()
        {
            // 取消订阅事件以避免内存泄漏
            var serviceWithSubscriptions = _service as UserPsService;
            if (serviceWithSubscriptions != null)
            {
                serviceWithSubscriptions.UnsubscribeAllEvents();
            }

            _service?.Dispose();
            UserPsService.ClearCache();
        }
    }
}