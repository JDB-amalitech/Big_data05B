# Live shopper activity: does it work, and is it the right size?

**To:** Nana Adjei, Head of Operations · **From:** Joseph, data engineering · **Date:** 20 December 2026

## The short answer
**Yes. You can now see what shoppers are doing within seconds, and the numbers can be trusted.**
On a real run, new shopper activity was ready to query **4 to 6 seconds** after it arrived, and never
more than 12.4 seconds, well inside your 30-second limit. A live scoreboard shows views, cart adds and
purchases for each category, minute by minute, and updates every 5 seconds.

## Can a re-upload double-count? No.
Every shopper action carries its own reference number, and the system refuses to store the same one
twice. We repeated last month's outage on purpose, re-sending 50 files of an afternoon's activity:
**not a single action was counted again**, in the raw records or on the scoreboard. The same protection
covers files arriving out of order or late, and the system restarting after a failure.

## Numbers you can trust
- Every line the storefront sends is either counted once or set aside with a written reason
  (broken, duplicated or unreadable lines). On our test of 7,896 lines, every one was accounted for.
- The feed is messier than expected: purchases are spelled four different ways, about 1 in 90 prices
  is sent in pesewas instead of cedis, and many product categories are mislabelled. Each of these is
  corrected automatically. Without the corrections, **almost half of all purchases would have been
  missed** and some prices would have counted 100 times over.
- A day's purchases for Finance include late arrivals (some activity arrives hours late). The live
  scoreboard leaves out the rare actions that arrive more than 30 minutes late (about 4 in 1,000), so a
  minute's numbers stop changing once you have acted on them.

## It tells you when it falls behind
If shopper activity waits more than 30 seconds to appear, the on-call engineer gets **one** email,
a reminder every 15 minutes while it lasts, and one email when it is fixed. A flash sale does not flood
the inbox. Their first step and every recovery step are written down for someone who has never seen the system.

## Is it the right size?
Today the feed delivers about 26 shopper actions per second; a flash sale doubles that. [after load
test: the highest rate tested that stayed under 30 seconds, and where it broke.] Kloud Kart's expected
tripling, with a flash sale on top, is about 156 per second; on this ordinary machine that kept
activity fresh within activity fresh within about 6 seconds (95% of updates on a normal day arrived within 5.8 seconds).

We tested the live system ... seconds. We tested the live system at up to 192 times today's traffic. It stayed within 30 seconds up to
38 times today's traffic, including three times today's level, where most updates arrived within about
6 seconds. It starts falling behind somewhere between 38 and 96 times today's traffic; even then no
purchase was lost or counted twice, the figures simply arrived later. So it is **bigger than Kloud Kart
needs today**: a simpler, cheaper setup would also meet the 30-second promise at today's volume and at
triple it. We recommend keeping the current system for now, because it is built and tested, and moving
to the simpler setup only if growth stays below about 38 times today's level.

## Spotting the discount problem in time
A new signal flags any category where shoppers keep adding to cart but stop buying, compared with that
category's normal rate, over the last 15 minutes. That is last month's phone-accessories problem, raised
while the sale is still running.

## What we could not verify
- Real Finance figures: we checked our purchase totals against the files sent, not against Finance's own records.
- The live storefront: all tests used the web team's simulator.
- Activity whose reference number is genuinely reused for a different action is set aside for review,
  not counted; how often that happens in real life is unknown.