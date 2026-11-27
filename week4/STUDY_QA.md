# Week 4 Study Q&A: Deploying and Monitoring Agents on Databricks

Quick-check questions from each study step, with my answers and the corrected model answers.
Use this for revision before the Databricks Generative AI Engineer certification and interviews.

## Week map
| # | Notebook | Big idea |
|---|---|---|
| 1 | Lecture: Agent Deployment | Lifecycle (deploy → observe → evaluate → monitor), Databricks Apps vs Model Serving, DABs, resource injection, Unity Gateway |
| 2 | Demo: Deploying an Observable Agent | Deploy a basic agent app → add MLflow Tracing → add MCP tools → filter traces by tag |
| 3 | Lecture: Tool Integration and Observability | MCP (what it is, server types, lifecycle), MLflow Tracing, storing traces in UC |
| 4 | Demo: Tracing for Production Agents | Custom spans (`span_type`), metadata/attributes, session grouping for multi-turn, searching traces (API + SQL) |
| 5 | Lecture: Production Evaluation and Monitoring | Scorer types (built-in, Guidelines, custom prompt, custom function), multi-turn judges, online eval, sampling, scorer lifecycle, backfill |
| 6 | Lab: Online Evaluation, Multi-Turn | Deploy conversation judges, add custom scorers (UI + code), tune sampling rates, stop/delete scorers |
| 7 | Lab: Backfill and Query | Backfill a new scorer over old traces, query traces and assessments in UC with SQL |
| 8 | Appendix: Agent Bricks CLI | `init` → `dev` → `deploy`, `agent.toml` as the source of truth |

---

# Notebook 1: Agent Deployment on Databricks
*[1_Lecture_Agent_Deployment_on_Databricks](1_Lecture_Agent_Deployment_on_Databricks.ipynb)*

## Step 1: The Agent Lifecycle and Databricks Apps
*Sections A1 and B1*

### Key points
- **Four lifecycle stages:**
  1. **Deploy:** Databricks Apps, shipped with a bundle (DAB)
  2. **Observe:** MLflow Tracing on every request
  3. **Evaluate:** scorers and judges score traces as they arrive
  4. **Monitor:** manage scorers, backfill old traces, query traces in UC with SQL
- The stages are **incremental, not strictly sequential**: you can add tracing before deploying, attach scorers to a live agent, or backfill traces from weeks ago.
- **A Databricks App has:**
  - **Managed compute** (no clusters or VMs to configure)
  - **Its own service principal** (the app's identity, which decides which resources it can access)
  - **A unique URL** (`<app>.databricksapps.com`)
  - **Workspace integration** (Apps page: status, logs, redeploy)
- The service principal is granted only what the app needs. Examples:
  - `EXECUTE` on the model service
  - `CAN_EDIT` on the MLflow experiment
  - `SELECT` on a table
  - `CAN_USE` on a SQL warehouse
- In the app pattern, **the agent code itself is the deployment artifact**. The LLM still runs behind a model service.

### Q1. Name the four lifecycle stages and the Databricks tool for each.
- **My answer:** Deploy, Observe, Evaluate, Monitor. Databricks App with DAB, MLflow tracing, scorers and judges, and manage scorers / backfill / UC, respectively.
- **Verdict:** ✅ Correct

### Q2. Your deployed app fails with a permission error when it reads a UC table. Whose permissions do you check, and what grant is likely missing?
- **My answer:** The UC table permission is checked; it needs SELECT access.
- **Verdict:** ⚠️ Right grant, but the "whose" part is missing, and that's the key point.
- **Model answer:** Check the **app's service principal**, not your own user. The app runs as its service principal, so the classic trap is "it works in my notebook (I have SELECT) but fails in the app (the service principal doesn't)." Grant the service principal:
  - `SELECT` on the table
  - **`USE CATALOG`** on the catalog and **`USE SCHEMA`** on the schema (without these, `SELECT` alone still fails)
  - In the app pattern, the table is declared as a resource in `databricks.yml` so the grant is applied on deploy.

### Q3. Do you have to finish evaluation before you can deploy? Explain.
- **My answer:** Order doesn't matter much, since the stages are not strictly interdependent.
- **Verdict:** ✅ Correct
- **Add for a full answer:** The lifecycle is **incremental**: you can deploy first and then attach scorers to the live agent, or backfill old traces later. In practice you still run **offline evaluation on a test dataset (week 3) before going live**, and then **online evaluation** keeps scoring production traffic.

### 🎯 Exam-style
A deployed agent app must call a model service and log traces to an MLflow experiment. What is the correct way to give it access?
- A) Put a personal access token of the developer in the app code
- B) Grant the app's service principal EXECUTE on the model service and CAN_EDIT on the experiment
- C) Make the model service and experiment public to all workspace users
- D) Run the app on a cluster owned by the developer
- **My answer:** _pending (not answered yet)_
- **Answer:** **B**. Apps run as their own service principal with least-privilege grants. A is a security risk (a personal token in code that breaks when the person leaves), C over-grants access, and D isn't how Apps work (the compute is managed).

### 💼 Interview soundbite
> "I deploy agents as Databricks Apps. Each app runs as its own service principal, so I grant it least-privilege access: EXECUTE on the model service, CAN_EDIT on the MLflow experiment, and SELECT plus USE CATALOG and USE SCHEMA on the tables it reads. If something works in my notebook but fails in the app, the first thing I check is the service principal's grants."

---

## Step 2: Declarative Automation Bundles (DABs) and the two-step deploy
*Section B2*

### Key points
- A **DAB** is the project folder that *declares* the app and its resources as code (version it in Git, deploy it to dev, staging or prod).
- **Files you write:**
  - `agent.py`: the agent logic (OpenAI Agents SDK → Unity Gateway model service)
  - `server.py`: a **FastAPI** server that wraps the agent in HTTP endpoints
  - `chat.html`: an optional chat UI
  - `pyproject.toml`: Python dependencies
- **Configuration files:**
  - `databricks.yml`: the **bundle declaration**: app name, **resources** (model services, experiments, tables) and **permissions**
  - `app.yaml`: the **runtime manifest**: the **startup command** and **env vars** (a top-level `env:` section)
  - `requirements.txt`: installs `uv`, which the startup command uses
- **Two-step deploy:**
  1. `databricks bundle deploy` creates or updates the **app resource and its configuration** (resources, permissions).
  2. `databricks apps deploy <app-name> --source-code-path ...` pushes the **source code** to the running app (or use the Apps page).
- The two steps are **independent**: you can redeploy code without touching resources, and vice versa, which makes iteration faster.

### Q1. Which file declares the resources and permissions the app needs, and which file holds the startup command?
- **My answer:** `databricks.yml` for resources, `app.yaml` for the startup command.
- **Verdict:** ✅ Correct

### Q2. You only changed the system prompt in `agent.py`. Which deploy command do you need to run?
- **My answer:** `apps deploy`
- **Verdict:** ✅ Correct (`databricks apps deploy <app-name> --source-code-path ...`; no bundle deploy needed)

### Q3. You added a new UC table the agent must read. What do you change, and which command applies it?
- **My answer:** Add a resource, then run `bundle deploy`.
- **Verdict:** ✅ Correct
- **Add for a full answer:** Declare the table under the app's `resources` in **`databricks.yml`** with `SELECT`, then run `databricks bundle deploy` so the service principal is granted access. If you also changed `agent.py` to query the table, run **`apps deploy` as well** to push the new code.

### 🎯 Exam-style
What is the main purpose of `databricks bundle deploy` when deploying an agent as a Databricks App?
- A) It uploads and starts the latest application source code
- B) It creates or updates the app resource, its declared resources, and permissions
- C) It registers the agent as an MLflow model in Unity Catalog
- D) It runs the agent locally for testing
- **My answer:** B
- **Verdict:** ✅ Correct. A is `apps deploy`, C is the Model Serving pattern, and D is local dev.

### 💼 Interview soundbite
> "I package agents as Declarative Automation Bundles: `databricks.yml` declares the app's resources and permissions, and `app.yaml` holds the start command and env vars. Deployment is two independent steps: `bundle deploy` for infrastructure and permissions, `apps deploy` for code. A prompt change only needs `apps deploy`, so iteration takes seconds."

---

## Step 3: Databricks Apps vs Model Serving
*Section B3*

### Key points
- **Model Serving treats the agent as a model:** package it as an MLflow model → log → register in UC → serve behind a managed REST endpoint. Databricks owns the server, and you fit its predict-style interface.
- **Databricks Apps treats the agent as an application:** plain Python in Git, running as a web service. You own the routes, async behavior, streaming and UI; Databricks hosts it.
- In one line: Model Serving asks *"How do I host this artifact?"*; Apps asks *"How do I run this software?"*
- | | Model Serving | Databricks Apps |
  |---|---|---|
  | Unit of deployment | Versioned model artifact | Codebase / application |
  | Versioning | Model versions in the UC registry | Git commits and branches |
  | Server code | Databricks owns it | You own it, Databricks hosts it |
  | Iteration | Slower (repackage and redeploy) | Fast (redeploy in seconds, debug locally) |
  | Interaction | Request/response | Long-running, async, streaming |
  | Identity | Endpoint owner's credentials (automatic passthrough) or on-behalf-of-user | App service principal, the user's identity, or both |
  | Front end | Separate (for example the Review App) | Can ship its own chat UI |
- **Why Databricks recommends Apps for new custom agents:** agents behave like software (multi-step loops, tools, state, long runs, frequent changes), not like static models. There's a published migration path from Model Serving to Apps.
- **The same either way:** MLflow tracing and evaluation; governed access to UC functions, AI Search and foundation models.
- **Model Serving is still where the LLMs and classic ML models live.** Apps host the agent; serving endpoints host the models it calls.

### Q1. In one sentence each: what is the deployment unit in Model Serving, and what is it in Apps?
- **My answer:** _pending_

### Q2. Give two reasons why Databricks now recommends Apps for new custom agents.
- **My answer:** _pending_

### Q3. If the agent is deployed as an App, does Model Serving disappear from the architecture? Explain.
- **My answer:** _pending_

### 🎯 Exam-style
A team's agent runs a long multi-step tool loop, streams partial answers to users, ships its own chat UI, and has its prompts changed several times a day. Which deployment option fits best?
- A) Log the agent as an MLflow model and deploy it to a Model Serving endpoint
- B) Deploy the agent as a Databricks App using a bundle
- C) Run the agent as a scheduled Lakeflow Job
- D) Run the agent in a shared notebook that users open
- **My answer:** _pending_
