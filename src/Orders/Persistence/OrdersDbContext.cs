using Microsoft.EntityFrameworkCore;
using Orders.Ordering;
using Orders.Outbox;
using Orders.Sales;

namespace Orders.Persistence;

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();
    public DbSet<InboxReceipt> Inbox => Set<InboxReceipt>();
    public DbSet<SalesTotal> Sales => Set<SalesTotal>();

    protected override void OnModelCreating(ModelBuilder model)
    {
        model.Entity<Order>(order =>
        {
            order.ToTable("orders");
            order.HasKey(x => x.Id);
            order.Property(x => x.Id).HasColumnName("id").ValueGeneratedNever();
            order.Property(x => x.Units).HasColumnName("units");
        });

        model.ApplyConfiguration(new OutboxMessageConfiguration());

        model.Entity<InboxReceipt>(receipt =>
        {
            receipt.ToTable("inbox");
            receipt.HasKey(x => x.OrderId);
            receipt.Property(x => x.OrderId).HasColumnName("order_id").ValueGeneratedNever();
            receipt.Property(x => x.ProcessedAt).HasColumnName("processed_at");
        });

        model.Entity<SalesTotal>(total =>
        {
            total.ToTable("sales");
            total.HasKey(x => x.Singleton);
            total.Property(x => x.Singleton).HasColumnName("singleton").ValueGeneratedNever();
            total.Property(x => x.Units).HasColumnName("units");
            total.HasData(new SalesTotal());
        });
    }
}
