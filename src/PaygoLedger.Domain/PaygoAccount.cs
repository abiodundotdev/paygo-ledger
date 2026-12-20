namespace PaygoLedger.Domain;

public enum AccountStatus { Active, PaidOff }

public enum DeviceState { Unlocked, Locked, Released }

/// <summary>
/// Event-sourced aggregate for a device sold on a pay-as-you-go plan.
/// State is never stored directly: it is rebuilt by replaying the account's events in order.
/// Commands validate against current state and return new events; Apply mutates state from an event.
/// </summary>
public sealed class PaygoAccount
{
    private readonly Dictionary<string, decimal> _payments = new(StringComparer.Ordinal);
    private readonly HashSet<string> _reversed = new(StringComparer.Ordinal);

    public Guid Id { get; private set; }
    public string CustomerId { get; private set; } = "";
    public string DeviceSerial { get; private set; } = "";
    public string Currency { get; private set; } = "";
    public decimal DevicePrice { get; private set; }
    public decimal DailyRate { get; private set; }
    public decimal TotalPaid { get; private set; }
    public decimal CarriedRemainder { get; private set; }
    public DateOnly PaidThrough { get; private set; }
    public AccountStatus Status { get; private set; }
    public int Version { get; private set; }

    public decimal Outstanding => Math.Max(0m, DevicePrice - TotalPaid);

    public static PaygoAccount Rehydrate(IEnumerable<LedgerEvent> history)
    {
        var account = new PaygoAccount();
        foreach (var e in history) account.Apply(e);
        return account;
    }

    public static AccountOpened Open(Guid id, string customerId, string deviceSerial, decimal devicePrice,
        decimal deposit, decimal dailyRate, string currency, DateTimeOffset now)
    {
        if (string.IsNullOrWhiteSpace(customerId)) throw new LedgerRuleException("Customer id is required.");
        if (string.IsNullOrWhiteSpace(deviceSerial)) throw new LedgerRuleException("Device serial is required.");
        if (devicePrice <= 0) throw new LedgerRuleException("Device price must be positive.");
        if (dailyRate <= 0 || dailyRate > devicePrice) throw new LedgerRuleException("Daily rate must be positive and below the device price.");
        if (deposit < dailyRate || deposit >= devicePrice) throw new LedgerRuleException("Deposit must cover at least one day and be below the device price.");

        // The deposit counts towards the price and buys the first days of use.
        var days = (int)decimal.Floor(deposit / dailyRate);
        var paidThrough = DateOnly.FromDateTime(now.UtcDateTime).AddDays(days - 1);
        return new AccountOpened(id, now, customerId, deviceSerial, devicePrice, deposit, dailyRate,
            currency.ToUpperInvariant(), paidThrough);
    }

    /// <summary>
    /// Applies a payment. Idempotent on the provider's payment reference: a retried webhook returns no events.
    /// Money that does not buy a whole day is carried to the next payment instead of being lost.
    /// </summary>
    public IReadOnlyList<LedgerEvent> ApplyPayment(string reference, decimal amount, DateTimeOffset now)
    {
        if (string.IsNullOrWhiteSpace(reference)) throw new LedgerRuleException("Payment reference is required.");
        if (amount <= 0) throw new LedgerRuleException("Payment amount must be positive.");
        if (_payments.ContainsKey(reference)) return [];
        if (Status == AccountStatus.PaidOff) throw new LedgerRuleException("Account is already paid off.");

        var applied = Math.Min(amount, Outstanding); // never take more than is owed
        var pot = applied + CarriedRemainder;
        var days = (int)decimal.Floor(pot / DailyRate);
        var remainder = pot - days * DailyRate;

        // Credit starts from today if the device had already locked, so the customer is not charged for locked days.
        var today = DateOnly.FromDateTime(now.UtcDateTime);
        var start = PaidThrough < today ? today.AddDays(-1) : PaidThrough;
        var paidThrough = start.AddDays(days);

        var events = new List<LedgerEvent> { new PaymentApplied(Id, now, reference, applied, days, remainder, paidThrough) };
        if (TotalPaid + applied >= DevicePrice) events.Add(new AccountPaidOff(Id, now, TotalPaid + applied));
        return events;
    }

    /// <summary>Removes a charged-back payment and the days it bought.</summary>
    public IReadOnlyList<LedgerEvent> ReversePayment(string reference, DateTimeOffset now)
    {
        if (!_payments.TryGetValue(reference, out var amount)) throw new LedgerRuleException($"Payment '{reference}' was not found.");
        if (_reversed.Contains(reference)) return [];
        if (Status == AccountStatus.PaidOff) throw new LedgerRuleException("A paid-off account cannot be reversed; raise a manual adjustment.");

        var pot = CarriedRemainder - amount;
        var daysRemoved = 0;
        while (pot < 0) { pot += DailyRate; daysRemoved++; }
        return [new PaymentReversed(Id, now, reference, amount, daysRemoved, pot, PaidThrough.AddDays(-daysRemoved))];
    }

    public DeviceState DeviceStateOn(DateOnly date) =>
        Status == AccountStatus.PaidOff ? DeviceState.Released
        : date <= PaidThrough ? DeviceState.Unlocked
        : DeviceState.Locked;

    public void Apply(LedgerEvent e)
    {
        switch (e)
        {
            case AccountOpened o:
                Id = o.AccountId; CustomerId = o.CustomerId; DeviceSerial = o.DeviceSerial; Currency = o.Currency;
                DevicePrice = o.DevicePrice; DailyRate = o.DailyRate; TotalPaid = o.Deposit;
                CarriedRemainder = o.Deposit - decimal.Floor(o.Deposit / o.DailyRate) * o.DailyRate;
                PaidThrough = o.PaidThrough; Status = AccountStatus.Active;
                break;
            case PaymentApplied p:
                _payments[p.PaymentReference] = p.Amount; TotalPaid += p.Amount;
                CarriedRemainder = p.CarriedRemainder; PaidThrough = p.PaidThrough;
                break;
            case PaymentReversed r:
                _reversed.Add(r.PaymentReference); TotalPaid -= r.Amount;
                CarriedRemainder = r.CarriedRemainder; PaidThrough = r.PaidThrough;
                break;
            case AccountPaidOff:
                Status = AccountStatus.PaidOff;
                break;
            default:
                throw new InvalidOperationException($"Unknown event {e.GetType().Name}");
        }
        Version++;
    }
}

public sealed class LedgerRuleException(string message) : Exception(message);
