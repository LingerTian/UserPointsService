using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace UserPointsService.Core.Models.Events
{
    public class PointsUpdatedEventArgs : EventArgs
    {
        public string? UserId { get; set; }
        public int NewBalance { get; set; }
        public int PointsAdded { get; set; }
        public string? Reason { get; set; }
        public DateTime Timestamp { get; set; } = DateTime.UtcNow;
    }

    public class RewardEventArgs : EventArgs
    {
        public string? UserId { get; set; }
        public int RewardPoints { get; set; }
        public string? RewardType { get; set; }
        public string? CampaignId { get; set; }
        public DateTime GrantedAt { get; set; } = DateTime.UtcNow;
    }

    public class PointsExpiredEventArgs : EventArgs
    {
        public string? UserId { get; set; }
        public int ExpiredPoints { get; set; }
        public DateTime ExpiredAt { get; set; } = DateTime.UtcNow;
    }
}
