# Week 1 Study Q&A

Quick-check questions from each study step, with my answers and the corrected model answers.
Use this for revision before the Databricks Generative AI Engineer certification and interviews.

---

# Notebook 01: Retrieval Agents and Lakebase Search
*[01_Lecture_Retrieval_Agents_and_Lakebase_Search_on_Databricks](01_Lecture_Retrieval_Agents_and_Lakebase_Search_on_Databricks.ipynb)*

## Step 1: Why Retrieval Agents?
*Section A1*

### Key points
- LLMs have three hard limits that prompting alone can't fix:
  - **Knowledge cutoff:** nothing after the training date.
  - **Hallucination:** confident, made-up facts when the model lacks data.
  - **Missing private context:** it never saw your internal documents.
- **RAG (Retrieval-Augmented Generation):** first **retrieve** the relevant chunks of your data, put them in the prompt, then the LLM **generates** an answer grounded in them.
- Analogy: no RAG is a closed-book exam; RAG is an open-book exam.
- **Retrieval agent:** a system that finds and supplies the right context to the LLM.

### Q1. The leave policy changed yesterday. Which problem stops a plain LLM from answering correctly?
- **My answer:** Knowledge cutoff. The LLM was not trained on the recent policy.
- **Verdict:** ✅ Correct
- **Add for a full answer:** An internal policy is also **missing private context**. Real cases often hit several limits at once, and RAG fixes them together.

### Q2. What happens in the R step and the G step of RAG?
- **My answer:** R = retrieving relevant information. G = the LLM generates the response.
- **Verdict:** ✅ Correct
- **Model answer:** R searches an index of your documents for the chunks most relevant to the question. G passes those chunks plus the question to the LLM, which answers **grounded in the chunks**, ideally with citations.

### 💼 Interview soundbite
> "RAG fixes the three things prompting can't: knowledge cutoff, hallucination and missing private data. We retrieve governed, up-to-date chunks at query time and make the model answer from them with citations, so we never have to retrain the model when the documents change."

---

## Step 2: The Four-Stage Retrieval Pipeline
*Section A2*

### Key points
- **① Indexing (offline):** ingest and parse → chunk → embed → store in a vector index, plus metadata.
- **② Retrieval (online):** receive the query → plan and route (pick sources, write sub-queries) → search → **rerank** → evidence set.
- **③ Generation (online):** the LLM answers grounded in the retrieved chunks, **with source citations**.
- **④ Feedback loop:** traces, LLM judges and human feedback are used to improve retrieval and generation.
- **Embedding:** a vector (a list of numbers) that represents meaning. Similar meaning means nearby vectors.

### Q1. Why split documents into chunks instead of giving the LLM the whole 300-page PDF?
- **My answer:** To make the search refined to the relevant section.
- **Verdict:** ✅ Correct
- **Add for a full answer:**
  - The context window is limited.
  - Fewer tokens means lower cost and latency.
  - Irrelevant text distracts the model ("lost in the middle").
  - Citations become precise.

### Q2. You add 10 new policy PDFs. Which stage must run again?
- **My answer:** Indexing. The updated vector index will include the 10 new docs.
- **Verdict:** ✅ Correct

### Q3. What is a vector?
- **My answer:** A list of numbers produced by embedding.
- **Verdict:** ✅ Correct
- **Add for a full answer:** The numbers encode **meaning**, so texts with similar meaning have vectors that are close together, measured by cosine distance.

### 💼 Interview soundbite
> "Every RAG system has four stages: offline indexing (parse, chunk, embed, index), online retrieval (search plus rerank), grounded generation with citations, and a feedback loop driven by traces and judges. When answers are bad, I check which stage failed before changing the prompt."

---

## Step 3: Prompt vs Context vs Harness Engineering
*Section B1 (done 2026-11-18; my individual answers were not recorded. Score: 3/4)*

### Key points
- **Prompt engineering:** the instruction text, meaning system instructions, few-shot examples and the user prompt. Works at the level of a single query.
- **Context engineering:** everything the model sees at inference time.
  - Prompt + **retrieval/RAG** (AI Search, Lakebase Search)
  - **Memory across sessions** (Lakebase)
  - **Tool context** (MCP + UC functions)
  - **Governance** (Unity Catalog)
  - The question it answers: *"What does the model see?"*
- **Harness engineering:** the runtime and scaffolding around the model.
  - Sandboxes (Serverless)
  - Durable storage (UC Volumes + Lakebase)
  - Feedback and self-verification (MLflow / Agent Evaluation)
  - Guardrails and human-in-the-loop (Unity Gateway)
  - Observability (MLflow Tracing + inference tables)
  - The question it answers: *"How does the system operate?"*
- Each layer contains the one before it: prompt ⊂ context ⊂ harness.
- Analogy: writing the exam question → designing the exam room → running the whole institution.

### Q. Where does agent memory across sessions belong?
- **My answer:** Harness engineering
- **Verdict:** ❌ Corrected
- **Model answer:** **Context engineering.** Memory is information the model *sees* in its input. Harness engineering is the machinery that *runs* the agent: guardrails, sandboxes, evaluation and tracing.

### 💼 Interview soundbite
> "Prompt engineering is the instruction text. Context engineering decides everything the model sees: retrieved chunks, memory, tool definitions and permissions. Harness engineering is the runtime around it: guardrails, sandboxes, tracing and evaluation loops that make the agent reliable in production."

---

## Step 4: Retrieval Approaches on Databricks
*Section C (done 2026-11-18; score 3/3)*

### Key points
- **Genie Agent:** the **recommended** managed RAG option. Attach a UC volume and Databricks parses, chunks, indexes (in Lakebase) and searches with no pipeline code.
  - **Structured data** (tables, views, metric views) works in **Chat and Agent mode**.
  - **Unstructured files** (PDF, Word, PowerPoint, images) in volumes work in **Agent mode only**.
- **Knowledge Assistant:** **legacy** managed RAG.
  - Bring your own AI Search index and chunking.
  - Attach up to 10 sources.
  - Files over 50 MB are skipped.
- **Custom agent:** code-first (LangGraph, OpenAI Agents SDK, DSPy, plain Python), with unlimited flexibility.
- **Declarative vs code-first:**
  - Declarative: setup in minutes, optimized automatically through feedback.
  - Code-first: setup takes hours to days, tuned by hand, but supports novel or multi-step architectures.
- KA knowledge sources:
  - Files in a UC Volume
  - An AI Search index
  - A UC table / file table (streaming table or CDF enabled, with a `content` column plus a metadata struct)

### Q. A team needs Q&A over policy PDFs, delivered quickly. Which approach should they use, and which mode must they use?
- **Model answer:** A Genie Agent with the volume attached, used in **Agent mode**, because unstructured files are only available there.

### 💼 Interview soundbite
> "On Databricks I start declarative: a Genie Agent over a governed UC volume gives high-quality document Q&A in minutes. I only go code-first when the use case needs a custom architecture, such as multi-step tool use or a novel retrieval strategy."

---

## Step 5: Lakebase
*Section D (done 2026-11-18)*

### Key points
- **Lakebase:** a fully managed, serverless **Postgres** built into Databricks. It's an **OLTP** database (many small, fast reads and writes), while the lakehouse handles analytics.
- It separates stateless compute from durable storage. That gives **autoscaling**, **scale-to-zero**, **instant branching** and **fast failover**.
- Uses:
  - Low-latency apps
  - **Synced tables** from UC Delta tables
  - **Online feature store**
  - **Agent state and memory store**
- Governed through Unity Catalog.

### 💼 Interview soundbite
> "Lakebase is Databricks' managed Postgres. I use it where agents need low-latency reads and writes, such as conversation memory and state, or app data synced from Delta, while keeping one governance model through Unity Catalog."

---

## Step 6: Lakebase Search
*Sections E and E1 (done 2026-11-18)*

### Key points
- **`lakebase_vector`:**
  - ANN search through the `lakebase_ann` index, with **pgvector-compatible** syntax.
  - Uses **IVF + RaBitQ** quantization, scales to 1B+ vectors, builds 50–100× faster than HNSW, and the index **survives scale-to-zero**.
- **`lakebase_text`:**
  - **BM25** keyword search through the `lakebase_bm25` index, compatible with `tsvector`.
  - **Top-K pushdown (Block-Max WAND)** scores only the best K results instead of every match.
- **Vector** search matches by **meaning**: "laptop won't power on" finds "machine is dead, no lights". **Keyword** search matches **exact terms** (names, codes, IDs).
- **Hybrid** search runs both and merges them with **RRF (Reciprocal Rank Fusion)**. Results ranked well by both lists rise to the top.
- **When to use Lakebase Search instead of AI Search:** when the data already lives in an operational database, so one SQL query can search, JOIN and enforce permissions in a single transaction.

### 💼 Interview soundbite
> "Vector search catches paraphrases, keyword search catches exact product names and error codes, so I default to hybrid with RRF. RRF merges by rank rather than raw score, which avoids having to normalize cosine distance against BM25."

---

## Revision pass (cert focus, started 2026-11-27)

### R1: Why RAG? RAG vs prompting vs fine-tuning
*Section A1*

#### Key points
- Three LLM limits: knowledge cutoff, hallucination, missing private context.
- **Prompt engineering** changes the *instructions*. It can't add knowledge the model doesn't have.
- **RAG** adds *knowledge* at query time.
  - Best for facts that change or are private.
  - Updating it means re-indexing, not retraining.
  - Gives **citations** and respects **permissions** (the user only retrieves what they're allowed to see).
- **Fine-tuning** changes the model's *behavior/style/format* (tone, output structure, domain jargon). It's a poor way to add changing facts: the facts go stale, retraining is expensive, there are no citations, and there's no per-user access control.
- Usual order: prompt engineering → RAG → fine-tuning only if still needed. They can be combined.

#### Q1. Your support bot gives answers that sound right but uses a return window that's out of date. Is this fixed by better prompting, RAG, or fine-tuning? Why?
- **My answer:** _pending_

#### Q2. Give two reasons why fine-tuning is a poor way to teach a model your company's policies.
- **My answer:** _pending_

#### Q3. When *would* fine-tuning be the right choice?
- **My answer:** _pending_

#### 🎯 Exam-style
A company wants an assistant that answers questions about internal HR documents, which are updated weekly. Answers must cite the source document. What should they do?
- A) Fine-tune a foundation model on the HR documents every week
- B) Put all the HR documents in the system prompt
- C) Build a RAG application that retrieves from an index of the HR documents
- D) Use a larger LLM with a more recent knowledge cutoff
- **My answer:** _pending_

---

# Notebook 02: Creating a Genie Agent for Unstructured Data
*[02_Demo_Creating_a_Genie_Agent_for_Unstructured_Data](02_Demo_Creating_a_Genie_Agent_for_Unstructured_Data.ipynb) (paused; skipped ahead to notebook 03)*

## Step 1: Setup and the volumes
### Q. Why write a description for each volume?
- **My answer:** _pending_
- **Model answer:** The agent reads the descriptions to decide **which source to search** for a question (routing). A vague description leads to the wrong source and a worse answer.

---

# Notebook 03: Information Retrieval with Lakebase Search
*[03_Lab_Information_Retrieval_with_Lakebase_Search](03_Lab_Information_Retrieval_with_Lakebase_Search.ipynb). Extra source: YouTube "Lakebase Search for AI agents" (AbcoeO7iGGg)*

## Step 1: Section A, Setup
*Sections A, A1, A2, A3 + video chapters 2–4 and 12–16*

### Key points
- **Agents make search an OLTP workload:** they keep writing chats, memories and outputs that must be searchable immediately, and they run many concurrent queries. So search belongs **inside the database**, not in a separate vector DB that needs a sync pipeline.
- The project name comes from `current_user()`: take the part before `@`, change `.` and `_` to `-`, then add `-lb-search`. The setup script finds the project by that exact name.
- **Enable Lakebase Search** turns on two extensions:
  - `lakebase_vector` (pgvector-compatible, provides `<=>`)
  - `lakebase_text` (BM25, provides `<@>`)
- **`doc_chunks`** columns:
  - `chunk_text`
  - `embedding VECTOR(1024)`
  - `chunk_tsvector`
  - Indexes: `lakebase_ann` and `lakebase_bm25` (`doc_chunks_ts_idx`)
- **Three ways to build a searchable table:** from scratch, an existing table, or **sync from UC**. All three end with *build the two indexes*.
- **Video pipeline (sync from UC):** Delta + **CDF** → **Lakeflow Job** with a table-update trigger → **Spark Declarative Pipeline** (streaming table → materialized view using `ai_prep_search()` to chunk and `ai_query()` to embed) → **synced table** → Lakebase Search. Heavy work runs in Spark, and Lakebase only serves queries.
- Scale-to-zero is safe because storage and compute are separate: the index stays in durable storage.

### Q1. Give one reason why agents make search an OLTP workload.
- **My answer:** _pending_

### Q2. What two things does "Enable Lakebase Search" add, and which operator does each provide?
- **My answer:** _pending_

### Q3. Why store both `embedding` and `chunk_tsvector` for the same text?
- **My answer:** _pending_

### Q4. In the sync-from-UC pipeline, why do chunking and embedding run in Spark and not in Lakebase?
- **My answer:** _pending_

### 🎯 Exam-style
An agent saves user memories that must be retrievable **by meaning immediately after they are written**, and joined with the user's order history in Postgres. What is the best fit?
- A) A Genie Agent over a UC volume
- B) Lakebase Search on the Lakebase table that stores the memories
- C) A Delta table queried by a SQL warehouse
- D) A separate external vector database synced nightly
- **My answer:** _pending_
