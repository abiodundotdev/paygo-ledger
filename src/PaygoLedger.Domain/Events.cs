namespace PaygoLedger.Domain;

/// <summary>Base type for every fact recorded on a pay-as-you-go account stream.</summary>
public abstract record LedgerEvent(Guid AccountId, DateTimeOffset OccurredAt);

public sealed record AccountOpened(
    Guid AccountId, DateTimeOffset OccurredAt, string CustomerId, string DeviceSerial,
    decimal DevicePrice, decimal Deposit, decimal DailyRate, string Currency, DateOnly PaidThrough)
    : LedgerEvent(AccountId, OccurredAt);

/// <summary>A payment was applied. CreditDays is how many days of device use it bought.</summary>
public sealed record PaymentApplied(
    Guid AccountId, DateTimeOffset OccurredAt, string PaymentReference, decimal Amount,
    int CreditDays, decimal CarriedRemainder, DateOnly PaidThrough)
    : LedgerEvent(AccountId, OccurredAt);

/// <summary>A payment was charged back by the mobile-money provider; its credit days are removed.</summary>
public sealed record PaymentReversed(
    Guid AccountId, DateTimeOffset OccurredAt, string PaymentReference, decimal Amount,
    int CreditDaysRemoved, decimal CarriedRemainder, DateOnly PaidThrough)
    : LedgerEvent(AccountId, OccurredAt);

/// <summary>The device price is fully paid; the device is released to the customer for good.</summary>
public sealed record AccountPaidOff(Guid AccountId, DateTimeOffset OccurredAt, decimal TotalPaid)
    : LedgerEvent(AccountId, OccurredAt);
