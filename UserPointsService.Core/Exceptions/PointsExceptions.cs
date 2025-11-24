using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace UserPointsService.Core.Exceptions
{
    public class PointsServiceException : Exception
    {
        public string ErrorCode { get; }
        public string? UserId { get; }

        public PointsServiceException(string message, string errorCode, string? userId = null)
            : base(message)
        {
            ErrorCode = errorCode;
            UserId = userId;
        }

        public PointsServiceException(string message, string errorCode, Exception innerException, string? userId = null)
            : base(message, innerException)
        {
            ErrorCode = errorCode;
            UserId = userId;
        }
    }

    public class UserNotFoundException : PointsServiceException
    {
        public UserNotFoundException(string userId)
            : base($"User not found: {userId}", "USER_NOT_FOUND", userId)
        {
        }
    }

    public class PointsCalculationException : PointsServiceException
    {
        public PointsCalculationException(string message, string? userId = null)
            : base(message, "POINTS_CALCULATION_ERROR", userId)
        {
        }
    }

    public class RepositoryException : PointsServiceException
    {
        public RepositoryException(string message, Exception innerException, string? userId = null)
            : base(message, "REPOSITORY_ERROR", innerException, userId)
        {
        }
    }
}
