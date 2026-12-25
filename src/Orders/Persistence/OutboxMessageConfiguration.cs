using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Metadata.Builders;
using Orders.Ordering;
using Orders.Outbox;

namespace Orders.Persistence;

internal sealed class OutboxMessageConfiguration : IEntityTypeConfiguration<OutboxMessage>
{
    public void Configure(EntityTypeBuilder<OutboxMessage> message)
    {
        message.ToTable("outbox");
        message.HasKey(x => x.OrderId);
        message.HasOne<Order>().WithOne().HasForeignKey<OutboxMessage>(x => x.OrderId)
            .OnDelete(DeleteBehavior.Restrict);
        message.Property(x => x.OrderId).HasColumnName("order_id").ValueGeneratedNever();
        message.Property(x => x.Payload).HasColumnName("payload").HasColumnType("jsonb");
        message.Property(x => x.TraceParent).HasColumnName("trace_parent");
        message.Property(x => x.CreatedAt).HasColumnName("created_at");
        message.Property(x => x.AvailableAt).HasColumnName("available_at");
        message.Property(x => x.PublishedAt).HasColumnName("published_at");
        message.Property(x => x.LeaseId).HasColumnName("lease_id");
        message.Property(x => x.Attempts).HasColumnName("attempts");
        message.Property(x => x.LastError).HasColumnName("last_error");
        message.HasIndex(x => new { x.PublishedAt, x.AvailableAt, x.CreatedAt, x.OrderId });
    }
}
