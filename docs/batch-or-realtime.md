# Batch or real-time scoring?

Fill this in after you have run the scoring job. It is your answer to a likely interview question.

| Question | This project | What would change the answer |
|---|---|---|
| Who uses the score, and when? | Care team, the next morning | A nurse deciding during the discharge itself |
| How fresh must the inputs be? | Yesterday's data is enough | A lab result from the last hour changes the decision |
| How fast must the answer be? | Minutes | Under a second |
| How many rows at once? | Thousands | One at a time |
| Measured scoring time | ___ seconds for ___ rows | |
| Decision | Batch | |

**Reasoning in two sentences:** ___

**If it became real-time, I would need:** an online copy of the features, a serving endpoint, latency monitoring, and a fallback when the endpoint is down.
