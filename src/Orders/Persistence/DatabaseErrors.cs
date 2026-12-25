using System.Data.Common;
using Microsoft.EntityFrameworkCore;

namespace Orders.Persistence;

internal static class DatabaseErrors
{
    // SQLSTATE 23505 is a unique constraint violation. Other write failures must propagate.
    public static bool IsDuplicateKey(this DbUpdateException error) =>
        error.InnerException is DbException { SqlState: "23505" };

    public static bool IsTransient(Exception error) =>
        error is TimeoutException or DbException { IsTransient: true } ||
        error.InnerException is not null && IsTransient(error.InnerException);
}
