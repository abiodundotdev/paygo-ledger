using PaygoLedger.Domain;

namespace PaygoLedger.Tests;

public class PaygoAccountTests
{
    private static readonly DateTimeOffset Day1 = new(2026, 1, 1, 9, 0, 0, TimeSpan.Zero);

    private static PaygoAccount NewAccount(decimal price = 10_000m, decimal deposit = 1_000m, decimal daily = 100m) =>
        PaygoAccount.Rehydrate([PaygoAccount.Open(Guid.NewGuid(), "cus-1", "SN-1", price, deposit, daily, "kes", Day1)]);

    [Fact]
    public void Deposit_buys_the_first_days_of_use()
    {
        var a = NewAccount();
        Assert.Equal(new DateOnly(2026, 1, 10), a.PaidThrough); // 1,000 / 100 = 10 days, day 1 included
        Assert.Equal(9_000m, a.Outstanding);
        Assert.Equal("KES", a.Currency);
        Assert.Equal(DeviceState.Unlocked, a.DeviceStateOn(new DateOnly(2026, 1, 10)));
        Assert.Equal(DeviceState.Locked, a.DeviceStateOn(new DateOnly(2026, 1, 11)));
    }

    [Fact]
    public void Payment_extends_paid_through_and_carries_the_remainder()
    {
        var a = NewAccount();
        foreach (var e in a.ApplyPayment("mpesa-1", 250m, Day1.AddDays(2))) a.Apply(e);
        Assert.Equal(new DateOnly(2026, 1, 12), a.PaidThrough); // 2 more days
        Assert.Equal(50m, a.CarriedRemainder);

        foreach (var e in a.ApplyPayment("mpesa-2", 50m, Day1.AddDays(3))) a.Apply(e);
        Assert.Equal(new DateOnly(2026, 1, 13), a.PaidThrough); // carried 50 + 50 = 1 day
        Assert.Equal(0m, a.CarriedRemainder);
    }

    [Fact]
    public void Retried_payment_reference_is_ignored()
    {
        var a = NewAccount();
        foreach (var e in a.ApplyPayment("mpesa-1", 300m, Day1)) a.Apply(e);
        Assert.Empty(a.ApplyPayment("mpesa-1", 300m, Day1));
        Assert.Equal(1_300m, a.TotalPaid);
    }

    [Fact]
    public void Credit_after_a_lock_starts_from_today()
    {
        var a = NewAccount();
        var payDay = Day1.AddDays(20); // locked since 11 Jan
        foreach (var e in a.ApplyPayment("mpesa-1", 300m, payDay)) a.Apply(e);
        Assert.Equal(new DateOnly(2026, 1, 23), a.PaidThrough); // 21, 22, 23 Jan
    }

    [Fact]
    public void Final_payment_pays_off_and_releases_the_device_without_overcharging()
    {
        var a = NewAccount(price: 1_500m, deposit: 1_000m);
        var events = a.ApplyPayment("mpesa-1", 900m, Day1);
        Assert.Contains(events, e => e is AccountPaidOff);
        foreach (var e in events) a.Apply(e);
        Assert.Equal(1_500m, a.TotalPaid); // only 500 of the 900 was taken
        Assert.Equal(AccountStatus.PaidOff, a.Status);
        Assert.Equal(DeviceState.Released, a.DeviceStateOn(new DateOnly(2030, 1, 1)));
        Assert.Throws<LedgerRuleException>(() => a.ApplyPayment("mpesa-2", 10m, Day1));
    }

    [Fact]
    public void Reversal_removes_the_days_the_payment_bought()
    {
        var a = NewAccount();
        foreach (var e in a.ApplyPayment("mpesa-1", 250m, Day1)) a.Apply(e);
        foreach (var e in a.ReversePayment("mpesa-1", Day1.AddDays(1))) a.Apply(e);
        Assert.Equal(new DateOnly(2026, 1, 10), a.PaidThrough);
        Assert.Equal(1_000m, a.TotalPaid);
        Assert.Equal(0m, a.CarriedRemainder);
        Assert.Empty(a.ReversePayment("mpesa-1", Day1.AddDays(2)));
    }

    [Theory]
    [InlineData(0, 100, 10)]     // no price
    [InlineData(1000, 50, 100)]  // deposit below one day
    [InlineData(1000, 1000, 10)] // deposit equals price
    public void Invalid_plans_are_rejected(decimal price, decimal deposit, decimal daily) =>
        Assert.Throws<LedgerRuleException>(() => PaygoAccount.Open(Guid.NewGuid(), "c", "s", price, deposit, daily, "KES", Day1));
}
