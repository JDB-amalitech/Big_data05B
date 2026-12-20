# Improvement beyond the brief: a "carts not turning into purchases" signal

## Why it is worth it to Nana
Last month's phone-accessories sale is her example: shoppers added to cart but did not check out,
which meant the discount was not enough, and nobody noticed in time. The scoreboard shows the counts,
but someone still has to spot the pattern while watching four categories during a busy sale.
This signal spots it for them.

## What it does
`cart_conversion_now` (`sql/005_cart_conversion.sql`) compares, per category, the share of cart adds
that became purchases **in the last 15 minutes** with the same category's share **so far today**.
It flags **LOW** when, in the last 15 minutes, there were at least 20 cart adds and fewer than half
the usual share became purchases.
- "At least 20 cart adds" stops tiny numbers from raising false alarms.
- "Half the usual share" compares each category with itself, because groceries and appliances
  convert very differently.
- It reads only the scoreboard, so it is as fresh and as duplicate-safe as the scoreboard.

```sql
SELECT * FROM cart_conversion_now;
```

## Proof
The simulator does not reproduce a failing discount, so on real runs every category shows `normal`.
`sql/test_cart_conversion.sql` builds the situation inside a transaction that is rolled back (no data
left behind): a category converting about 27% of carts during the day, then 3 purchases from 60 cart
adds in the last 15 minutes (5%). The view flags it **LOW**.

## What it would take next
The same check could send an email through the freshness alert's channel; it is a view today so the
analyst can tune the two thresholds with Nana first.