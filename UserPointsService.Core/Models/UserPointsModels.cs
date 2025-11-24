using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace UserPointsService.Core.Models
{
    public class AddPointsResult
    {
        public bool Success { get; set; }
        public int? NewBalance { get; set; }
        public string? Error { get; set; }
        public DateTime ProcessedAt { get; set; } = DateTime.UtcNow;
    }

    public class BatchAddPointsResult
    {
        public bool Success { get; set; }
        public List<AddPointsResult>? Results { get; set; }
        public int TotalProcessed => Results?.Count ?? 0;
        public int SuccessfulCount => Results?.Count(r => r.Success) ?? 0;
        public int FailedCount => Results?.Count(r => !r.Success) ?? 0;
    }

    public class UserPoints
    {
        public string? UserId { get; set; }
        public int Points { get; set; }
        public DateTime UpdatedAt { get; set; }
        public DateTime? ExpiresAt { get; set; }
    }

    public class PointsRequest
    {
        public string? ActionType { get; set; } // "order", "review", "login"
        public decimal Amount { get; set; }
        public string? ReferenceId { get; set; }
        public string? Description { get; set; }
        public DateTime RequestedAt { get; set; } = DateTime.UtcNow;
    }

    public class PointsAssignment
    {
        public string? UserId { get; set; }
        public PointsRequest? Request { get; set; }
        public DateTime AssignedAt { get; set; } = DateTime.UtcNow;
    }

    public class User
    {
        public string? Id { get; set; }
        public string? Name { get; set; }
        public string? Email { get; set; }
        public int CurrentPoints { get; set; }
        public DateTime LastActive { get; set; }
        public DateTime CreatedAt { get; set; }
        public bool IsActive { get; set; } = true;
    }
}
