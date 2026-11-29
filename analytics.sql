-- AI disclosure: drafted with help from Claude (Anthropic); reviewed and tested by the student.
-- CST8916 Assignment 2 - ShopStream promotion analytics (Azure Stream Analytics job query)
--
-- Input alias : [clickstream-input]  Event Hub "clickstream", JSON, UTF-8
-- Output alias: [traffic-output]     device traffic per 10-second window
-- Output alias: [alert-output]       product-click spike alerts
-- Output alias: [feed-output]        Event Hub "clickstream-feed": raw events for the Flask consumer
--
-- TIMESTAMP BY makes every window use the UTC time Flask recorded in "timestamp",
-- not the time the event happened to arrive at Event Hubs.

WITH StoreEvents AS (
    SELECT *
    FROM [clickstream] TIMESTAMP BY [timestamp]
)

-- Q1: Which devices are generating traffic?
-- Tumbling window = fixed, non-overlapping 10-second reporting periods.
-- All store events count (not just clicks). A device with no events in a
-- window produces no row, which is how GROUP BY behaves by default.
SELECT
    System.Timestamp() AS window_end,
    deviceType          AS device_type,
    COUNT(*)            AS event_count
INTO [traffic-output]
FROM StoreEvents
GROUP BY deviceType, TumblingWindow(second, 10)

-- Q2: When does interest in products spike?
-- Sliding window = "any 10 seconds": it is evaluated every time a click enters
-- or leaves, so bursts that straddle a tumbling boundary are still caught.
-- No deviceType in GROUP BY: clicks from every shopper and device count
-- toward the same store-wide alert.
SELECT
    System.Timestamp() AS alert_time,
    COUNT(*)            AS click_count
INTO [alert-output]
FROM StoreEvents
WHERE event_type = 'product_click'
GROUP BY SlidingWindow(second, 10)
HAVING COUNT(*) >= 3

-- Pass-through for the recent-event feed (Event Hubs Basic tier).
-- Basic allows only the $Default consumer group per hub, and this job now reads
-- "clickstream" on $Default. The job forwards every original event to a second
-- hub, and the Flask consumer reads that hub instead of competing for $Default.
-- It reads StoreEvents (not the input directly) because every reference to an
-- input in one job must use the same TIMESTAMP BY.
SELECT *
INTO [feed-output]
FROM StoreEvents
