# Exercise 8: The crash report, live

## My decision: B, alert early, correct later

I chose architecture B.  
One stream does the work for both teams.  
It waits 30 s for late records, so the counts end up complete, but it does not hold the alerts back. With output mode update, Spark writes a row as soon as a user has 3 severe crashes in an interval, and again every time the count goes up. The on-call engineer pages on the first message of a problem, the operations team keeps the last one.

Nobody waits for the alert, that is the whole idea of B. If anyone waits, it's the operations team, because a row of their report is only final about 30 s after its interval ends, once the watermark has passed it.  
The cost is on the reading side. crash_alerts is not a list of final rows anymore, the same key can come several times.  
Every reader of the topic has to know that, and keep either the first or the latest message per key. A page can say 3 crashes while the final count is 5, but that's fine for the pager, it only needs to know there is a problem.  
Spark also keeps every interval in its state for 30 s longer than the example did. The alerts and the report can't disagree, they are the same messages, read in two ways.

I didn't choose A, because every alert waits for the watermark. In my run its report was right, but p50 was 37.5 s and p95 was 50.9 s. I didn't choose C, because it needs two code paths, the stream and a batch job over the lake. In my run they disagreed on 57 problems, 36 were never paged and 21 were paged with another count. C's fast stream is the example, so the on-call engineer still misses problems with late crashes.

## How B did on my PC

The operations team got every row right, in both runs of B.  
For the on-call engineer it was close. In the check of section 7, half of the pages came at most 3.0 s after the interval ended, but p95 was 21.9 s, just over the 20 s limit. I ran the same check a second time at the end of the notebook, there p50 was 1.6 s and p95 16.7 s, so both teams were served.  
Two things make the slowest 5 %. A page can't come before the third crash is there, and some crashes arrive up to 30 s late, so a problem whose third crash is late gets paged late. My PC is slow, a micro-batch takes about 3.5 s, so a record waits for the batch that is running and then for its own one.  
In the second run the batches were a bit faster, about 3.1 s, and 2 s right after the restart instead of 5.8 s. With faster batches B would stay under 20 s. Even on my PC it was clearly the fastest of everything I ran, the example had p95 29.5 s, C 27.5 s and A 50.9 s.

## My query in Spark

```python
def start_query():
    # I wait 30 s for late records, they are late by up to 30 s, so none get lost
    records = read_stream().withWatermark("event_time", "30 seconds")
    # update mode: I write a row as soon as a user has 3 crashes, then again every time the count changes
    return write_alerts(crash_report(records), mode="update")
```

Spark runs my query in micro-batches, one after the other.  
Each one reads the new records of logs, updates the counts and writes the rows that changed into crash_alerts.  
The counts per interval and user are the state, Spark keeps them between micro-batches and saves them with the checkpoint.  
The watermark is the latest event time Spark has seen, minus 30 s.  
An interval stays in the state until the watermark is past its end, then Spark drops it.  
A record older than the watermark would be dropped too.  
The checkpoint is a folder where Spark notes every micro-batch, first which offsets it is going to read, and after the write, that the batch is done.

![the query list](ui-runs.png)

My check made two runs of crash_alerts, the one that failed at the simulated crash, and the restarted one.  
Both have the same ID, 69fe0fd6, but a different Run ID, e08ebb65 for the failed one and e5228fa2 for the restarted one.  
The ID is stored in the checkpoint, the Run ID is new at every start.  
The error of the failed run says it stopped after writing micro-batch 8, and its last finished batch is 7.  
The restarted run did not start from 0, it carried on with the same batch numbers, up to 31.  
So the restart reused the whole checkpoint, the query ID, the offsets of the unfinished batch 8, the state with all the open counts, and the watermark.  
The first batch after the restart already had 2,456 state rows, it did not start counting from 0.  
It ran batch 8 again with exactly the same offsets, that is where the 33 repeats come from.  
The two runs of the example are in the list too, with their own ID.

![batch duration and watermark gap](ui-delay.png)

Batch Duration is mostly between 3 and 4.5 s, the first batch after the restart took 5.8 s.  
Operation Duration shows where the time goes, about 1.4 s for writing the batch (addBatch) and about 1 s for saving the commit into the checkpoint.  
The checkpoint sits in a Windows folder that Docker mounts into the container, that makes it slow.  
Global Watermark Gap is about 34 s, the 30 s of the watermark plus the 3 to 4 s the query is behind.  
For B the gap does not delay the alerts, update mode writes a row in the same batch that changed it.  
So the alert delay is mostly the batch time, a record waits for the batch that is running and then for its own one, around 3 to 7 s in total.  
Many problems reach 3 crashes before their interval is even over, that is why p50 is only 3.0 s.  
In A every alert also waits for the gap, which is why A's p50 was 37.5 s.

![state rows and late rows dropped](ui-state.png)

Total state rows stay at about 2,200 to 2,800, with one peak of 3,500 right after the restart.  
That is one row per interval and user with at least one severe crash, around 600 per interval.  
About 4 intervals are open at a time, the current one plus 30 s of waiting.  
Removed state rows jump by about 600 every 10 s, each time a whole interval passes the watermark and gets dropped.  
State memory stays under 1.3 MB and doesn't grow, the watermark keeps it bounded.  
Late rows dropped by watermark is 0, the records are late by up to 30 s and the watermark waits 30 s, so nothing gets lost.  
So my query keeps about 40 s of counts and loses nothing.  
The example, with only 5 s, dropped late rows, and its report missed 37 problems.

The checkpoint behaves like architecture A of Exercise 7, the state file.  
Spark notes a batch as done only after writing it, so a crash in between means the batch gets written twice.  
Kafka can't take back the first write, so the duplicates end up in crash_alerts.  
Each message has the key interval plus user, so the readers can drop the duplicates, like the view of architecture C did in Exercise 7.

## The pager

In my run of B the pager got 744 messages and paged 617 times.  
It ignored 33 repeats and 94 updates.  
The updates come from output mode update, Spark writes a new row every time a count changes, for example 3 and then 4 crashes.  
The repeats come from the restart, batch 8 was written to Kafka, then the query stopped before the checkpoint noted it, so the new run wrote it again.  
Without its if, the on-call engineer would get a page for every message, 744 pages for 617 problems.  
That is 127 pages about problems the engineer already knows about.  
The if is what makes B usable for the on-call engineer.  
The second run of B looked the same, 775 messages, 629 pages, 54 repeats and 92 updates.

## The output of check_all

The check of section 7, the one the screenshots belong to.

```
    4 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   47 s  the query stopped right after writing alerts (simulated crash)
   50 s  query restarted from its checkpoint
  134 s  260,000 records written (13,014 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,014 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 617 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 3.0 s · p95 21.9 s        NOT MET
  problems paged                                        617 of 617 (100.0 %)
  messages in crash_alerts → pages                      744 → 617
    ignored: repeats (written again after the restart)  33
    ignored: updates (a new count, same problem)        94

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             617 of 617 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer NOT served (p95 21.9 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```

The same check a second time, at the end of the notebook.

```
    3 s  query started; writing 2,000 live records/s into `logs`
         watch it in the Spark UI (http://localhost:4040 -> Structured Streaming) and the topic crash_alerts in Kafka UI
   47 s  the query stopped right after writing alerts (simulated crash)
   49 s  query restarted from its checkpoint
  133 s  260,000 records written (13,016 late); waiting until the query has processed them

THE CHECK: 260,000 log records in 130 s, 13,016 of them late (by up to 30 s);
           your query was stopped once and restarted from its checkpoint.
THE TRUTH: 629 problems (a user with more than 2 severe crashes in one 10-second interval) in 8 intervals,
           counted over every record written, late ones included.

ON-CALL ENGINEER: a page at most 20 s after the interval ends, for 95 % of the problems
  delay of the page after the interval ends             p50 1.6 s · p95 16.7 s        MET
  problems paged                                        629 of 629 (100.0 %)
  messages in crash_alerts → pages                      775 → 629
    ignored: repeats (written again after the restart)  54
    ignored: updates (a new count, same problem)        92

OPERATIONS TEAM: a correct report, at least 99 % of the rows right, late records included
  rows correct (right problem, right count)             629 of 629 (100.0 %)          MET
    missing: a problem not in the report                0
    wrong count                                         0
    extra: in the report, but not a problem             0
  read from                                             ops_view(messages)

RESULT: on-call engineer served (p95 16.7 s, needs ≤ 20 s) · operations team served (100.0 % correct, needs ≥ 99 %)
```

## Extra: the example, A and C

I ran all of them on the same PC, one after the other, with the same check.  
The notebook has the full outputs.

```
                       on-call p50   on-call p95   problems paged   ops rows correct
example, 5 s, append        13.5 s        29.5 s       632 of 669             91.5 %
B, 30 s, update              3.0 s        21.9 s       617 of 617            100.0 %
A, 30 s, append             37.5 s        50.9 s       652 of 652            100.0 %
C, 5 s stream + lake        13.2 s        27.5 s       606 of 642            100.0 %
B again, same code           1.6 s        16.7 s       629 of 629            100.0 %
```

In the example the operations team is not served, only 91.5 % of the rows are right.  
It waits only 5 s, so crashes that are later than that get dropped, 37 problems are missing and 20 have a wrong count.  
On my PC the on-call engineer isn't served either.  
Its alerts come about 13 s after the interval, 5 s of watermark plus about two batches, and around the restart a whole interval came late.  
A is the opposite of the example, the report is right but every alert waits for the 30 s watermark.  
C serves the operations team with a batch job over the lake, which took 59 s.  
Its stream is the example, so the alerts and the report can disagree, 36 problems were never paged.
