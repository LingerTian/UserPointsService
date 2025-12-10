using UserPointsService.Core.Models;
using UserPointsService.Core.Models.Events;

namespace UserPointsService.Core.Services
{
    public interface IPointsCalculator
    {
        Task<int> CalculatePointsAsync(PointsRequest request);
        Task<bool> ValidateRequestAsync(PointsRequest request);
        Task<Dictionary<string, int>> GetPointsRulesAsync();
    }

    public interface IUserRepository
    {
        Task<User?> GetUserAsync(string userId);
        Task<bool> UpdateUserPointsAsync(string userId, int newPoints);
        Task<bool> UserExistsAsync(string userId);
        Task<List<User>> GetUsersByIdsAsync(List<string> userIds);
    }

    public interface IExternalRewardService
    {
        event EventHandler<RewardEventArgs>? RewardGranted;
        Task<bool> CheckRewardEligibilityAsync(string userId);
        Task<RewardResult> GrantRewardAsync(string userId, string rewardType);
        Task<bool> IsServiceAvailableAsync();
    }

    // 支持类
    public class RewardResult
    {
        public bool Success { get; set; }
        public int PointsAwarded { get; set; }
        public string? RewardId { get; set; }
        public string? ErrorMessage { get; set; }
        public DateTime AwardedAt { get; set; } = DateTime.UtcNow;
    }

    public class CacheOptions
    {
        public TimeSpan DefaultExpiry { get; set; } = TimeSpan.FromMinutes(30);
        public int MaxCacheSize { get; set; } = 10000;
        public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);
        public int MaxConcurrentOperations { get; set; } = 10;
    }
}