# Care Insights Lakehouse

A Databricks project that ingests hospital data, checks its quality, predicts 30-day readmission, scores new discharges in batch, and answers questions about care documents with a tested RAG pipeline. It deploys as a bundle to dev and prod. All data is synthetic.

```
generate files -> bronze -> silver + quality gate -> features -> batch scores -> governed gold view
                                  | false          \-> documents -> chunks -> search index -> RAG evaluation
                                  v
                              job fails visibly
```

## Where each skill is

| Skill in the job description | Where to look |
|---|---|
| Unity Catalog governance and access control | `resources/unity_catalog.yml` (schemas, grants), `notebooks/07` (column mask, row-level view, tags) |
| Workflows/Jobs and orchestration | `resources/jobs.yml` (dependencies, retries, if/else gate, schedule, parameters) |
| Infrastructure deployment and environment configuration | `databricks.yml` (dev and prod targets, variables), `.github/workflows/ci.yml` |
| AI fluency | `exercises/`, `docs/ai-review-log.md` |
| Predictive ML data pipelines | `notebooks/04`, `notebooks/05`, `src/care/transforms.py` |
| Model scoring | `notebooks/06`, `docs/batch-or-realtime.md` |
| Generative AI data pipelines | `notebooks/08`, `src/care/rag.py` |
| AI evaluation and troubleshooting | `notebooks/09` |

## Set up (all in the browser)

1. Create a free account at [Databricks Free Edition](https://docs.databricks.com/gcp/en/getting-started/free-edition-limitations.md) (this page lists its limits; the sign-up link is on databricks.com).
2. On github.com, click **+ > New repository**, name it `care-insights-lakehouse`, and click **Create repository**.
3. Click **uploading an existing file**. Unzip the project on your computer, open the folder, select everything inside it, and drag it into the browser. Click **Commit changes**. `databricks.yml` must sit at the top level of the repository, not inside another folder.
4. In Databricks, click **Workspace > Create > Git folder**, paste the repository URL, and click **Create Git folder**.
5. Open `notebooks/90_run_tests`, click **Run all**, and check that 17 tests pass.

## Deploy and run

1. In the Git folder, open `databricks.yml` and click the **deployments** icon.
2. Choose the **dev** target, click **Deploy**, and confirm. Databricks creates three schemas, a volume and three jobs. ([Official steps](https://docs.databricks.com/aws/en/dev-tools/bundles/workspace-deploy))
3. In the **Bundle resources** pane, run the jobs in this order:

| Order | Job | What to check |
|---|---|---|
| 1 | `care_daily_pipeline` | The quality gate passes. Scoring says "No champion model yet", which is expected. |
| 2 | `care_train_model` | Point-in-time AUC should be near 0.72 and leaky AUC near 0.86. |
| 3 | `care_daily_pipeline` again | About 7,900 discharges are scored and reconciled. |
| 4 | `care_daily_pipeline` again | "Nothing new to score". This proves that a rerun is safe. |
| 5 | `care_evaluate_rag` | Metrics in MLflow and one trace per question. |

To change a job parameter for one run, open the job, click the arrow next to **Run now**, and choose **Run now with different settings**.

## Make it yours

Do these before you put the project on your resume. They are what an interviewer will ask about.

1. **A new week arrives.** Run the daily job with `batch = 2`. Only about 85 new discharges should be scored. In the search index, one section changes, one disappears and one is added.
2. **Stop bad data.** Run with `max_quarantine_pct = 0.5`. Watch the gate stop scoring and the job turn red. Then use **Repair run** after fixing it.
3. **See access control work.** Query `patient_risk` in the gold schema: you see two of four regions, and masked record numbers. Add a row to `region_access` and look again. If your account lets you create groups, create `phi_readers`, add yourself, and see the names appear.
4. **Find a fault from traces.** Ask a friend to run `care_evaluate_rag` with `fault` set to `source`, `retrieval` or `prompt`, without telling you which. Name the layer from the MLflow traces.
5. **Improve retrieval.** Compare `top_k` 1, 3 and 5, and `query_type` `ANN` and `HYBRID`. Record recall and choose.
6. **Review AI code.** Read `exercises/ai_generated_job.py`, log its defects in `docs/ai-review-log.md`, fix them, then run `90_run_tests` with `folder = exercises`. Answers are in `docs/exercise-answers.md`.
7. **Release to prod.** Deploy the **prod** target. It uses separate schemas in the same workspace. Then add a test that fails, push it, and see GitHub Actions stop you.
8. **Add one thing of your own**, such as a new feature, a new data source or an alert email. Commit it separately, so your work is visible in the history.

## If something fails

| Message | What to do |
|---|---|
| Chat or embedding endpoint not found | Open **Serving**, pick a model you have, and change `chat_endpoint` or `embedding_endpoint` in `databricks.yml`. Redeploy. |
| Cannot create an AI Search endpoint | Free Edition allows one. Delete the old one, or put its name in `search_endpoint`. |
| Compute stops | You reached the daily quota. Continue after it resets. |
| LLM judges fail | Keep `use_judges = false`. The built-in checks do not need them. |
| A Python package version is not found | Remove the `==` version in that notebook's `%pip` line and run it again. |

## Learn as you go

I chose the videos by title and have not watched them, so skip any that do not suit you. The documentation is the reliable source.

| Topic | Read | Watch or browse |
|---|---|---|
| Unity Catalog | [Attribute-based access control](https://docs.databricks.com/aws/en/data-governance/unity-catalog/abac/) | [Getting started demo](https://answers.databricks.com/getting-started-unity-catalog-step-by-step-databricks-demo-ORMH3pQG8yM), [Row filters](https://www.youtube.com/watch?v=XToxaq7OE9o), [Column masking](https://www.youtube.com/watch?v=LCG7LX5nIfg) |
| Jobs | [Lakeflow Jobs study notes](https://github.com/savemycert/databricks-dea-study-guide/blob/main/notes/domain-4-working-with-lakeflow-jobs.md) | [Repair a failed run and add retries](https://www.youtube.com/watch?v=PjZKWZR829c) |
| Bundles and environments | [Bundle configuration](https://docs.databricks.com/aws/en/dev-tools/bundles/settings) | [Bundles intro](https://www.youtube.com/watch?v=WncLAngyO0I), [Bundles basics](https://www.youtube.com/watch?v=R1uE4lVCs6I), [Example repo with CI/CD](https://github.com/databricks-solutions/databricks-dab-examples), [Official example repo](https://github.com/databricks/bundle-examples/tree/main/knowledge_base) |
| Feature Store | [Point-in-time joins](https://docs.databricks.com/aws/en/machine-learning/feature-store/time-series.html) | [Getting started with Feature Store](https://www.youtube.com/watch?v=WZ-Uk_OkAHg) |
| Scoring | [Train models with feature tables](https://docs.databricks.com/aws/en/machine-learning/feature-store/train-models-with-feature-store) | |
| Search and RAG | [Create an index](https://docs.databricks.com/aws/en/ai-search/create-ai-search), [Retrieval quality](https://docs.databricks.com/aws/en/ai-search/retrieval-quality-eval) | [Vector Search and RAG playlist](https://www.youtube.com/playlist?list=PLagUJXpF3ZApBafbAeqffjUbzXUSBos1e) |
| Evaluation and traces | [RAG evaluation](https://mlflow.org/rag-evaluation/) | [MLflow tracing tutorial](https://www.youtube.com/watch?v=X5P-zvGGE0g), [Debugging with traces](https://www.youtube.com/watch?v=npiKufwkyoo) |

"Vector Search" is now called AI Search, and "Asset Bundles" are now Declarative Automation Bundles. Older videos use the old names.

## Status

The Spark logic, sample data and triage code are unit tested. The notebooks were checked against the published SDKs but had not been run in a Databricks workspace when this starter was written.
