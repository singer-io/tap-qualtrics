# tap-qualtrics

This is a [Singer](https://singer.io) tap that produces JSON-formatted data
following the [Singer spec](https://github.com/singer-io/getting-started/blob/master/docs/SPEC.md).

This tap:

- Pulls raw data from the [Qualtrics API](https://api.qualtrics.com).
- Extracts the following resources (51 streams across 11 groups):
  - Users, Groups, Audit, Libraries, Directories, Mailing Lists, Segments, Samples, Surveys, Distributions, Tickets
- Outputs the schema for each resource
- Incrementally pulls data based on the input state

---

## Streams

### Users

**[users](https://api.qualtrics.com/c9eeb409d7fe2-list-users)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[user](https://api.qualtrics.com/df14e6c98ea7f-get-user)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

### Groups

**[groups](https://api.qualtrics.com/0f7e43cc91c22-list-groups)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[group_users](https://api.qualtrics.com/1e833350364cf-list-users-in-group)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

### Audit

**[audit_events_types](https://api.qualtrics.com/e15904ed04110-list-event-types)**
- Primary keys: `name`
- Replication strategy: FULL_TABLE

**[audit_events](https://api.qualtrics.com/821e93ec17a62-list-events)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[audit_export_event_types](https://api.qualtrics.com/d2af757a5a36b-list-all-audit-event-types)**
- Primary keys: `name`
- Replication strategy: FULL_TABLE

**[audit_export](https://api.qualtrics.com/b77c1ac41d7db-retrieves-a-download-for-an-export-job)**
- Primary keys: `id`
- Replication strategy: INCREMENTAL
- Replication key: `timestamp`

### Libraries

**[libraries](https://api.qualtrics.com/7f0b7d82d44fc-list-libraries)**
- Primary keys: `libraryId`
- Replication strategy: FULL_TABLE

**[library_messages](https://api.qualtrics.com/1d60a66b340fa-list-library-messages)** *(child of libraries)*
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[libraries_survey_questions](https://api.qualtrics.com/a15d1b5f6d6bb-list-library-questions)** *(child of libraries)*
- Primary keys: `libraryId`, `category`
- Replication strategy: FULL_TABLE

**[library_blocks](https://api.qualtrics.com/0f7b2e8996ed2-list-library-blocks)** *(child of libraries)*
- Primary keys: `libraryId`, `category`
- Replication strategy: FULL_TABLE

**[library_surveys](https://api.qualtrics.com/2c55b7ff8b0c7-list-surveys)** *(child of libraries)*
- Primary keys: `libraryId`, `category`
- Replication strategy: FULL_TABLE

### Directories

**[directories](https://api.qualtrics.com/013df5106e3c7-list-directories-for-a-brand)**
- Primary keys: `directoryId`
- Replication strategy: FULL_TABLE

**[directories_contacts](https://api.qualtrics.com/d326cdc7e69ae-list-directory-contacts)** *(child of directories)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

**[contact_transactions](https://api.qualtrics.com/4d20708240964-list-contact-transactions)** *(child of directories_contacts)*
- Primary keys: `transactionId`
- Replication strategy: FULL_TABLE

**[contact_frequency_rules](https://api.qualtrics.com/4ba9faac17632-list-contact-frequency-rules)** *(child of directories)*
- Primary keys: `ruleId`
- Replication strategy: FULL_TABLE

**[opted_out_contacts](https://api.qualtrics.com/54f50780937be-list-opted-out-directory-contacts)** *(child of directories)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

**[transaction_batches](https://api.qualtrics.com/d476c17b493db-list-transaction-batches)** *(child of directories)*
- Primary keys: `batchId`
- Replication strategy: FULL_TABLE


### Mailing Lists

**[mailing_lists](https://api.qualtrics.com/dd83f1535056c-list-mailing-lists)** *(child of directories)*
- Primary keys: `mailingListId`
- Replication strategy: INCREMENTAL
- Replication key: `lastModifiedDate`

**[mailing_list_contacts](https://api.qualtrics.com/af95194dd116e-list-contacts-in-mailing-list)** *(child of mailing_lists)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

**[mailing_list_bounced_contacts](https://api.qualtrics.com/e254b2bc7d890-list-bounced-contacts-in-mailing-list)** *(child of mailing_lists)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

**[mailing_list_opted_out_contacts](https://api.qualtrics.com/f65f4f88f8c9c-list-opted-out-contacts-in-mailing-list)** *(child of mailing_lists)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

### Segments

**[segments](https://api.qualtrics.com/dd0fc3f656462-list-segments)** *(child of directories)*
- Primary keys: `segmentId`
- Replication strategy: INCREMENTAL
- Replication key: `lastModifiedDate`

**[segment_contacts](https://api.qualtrics.com/9df25057f5f14-list-contacts-in-segment)** *(child of segments)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

### Samples

**[samples](https://api.qualtrics.com/1b6abe392d030-list-samples)** *(child of directories)*
- Primary keys: `sampleId`
- Replication strategy: FULL_TABLE

**[sample_contacts](https://api.qualtrics.com/f7b8d90819090-get-sample-contacts)** *(child of samples)*
- Primary keys: `contactId`
- Replication strategy: FULL_TABLE

### Surveys

**[surveys](https://api.qualtrics.com/2c55b7ff8b0c7-list-surveys)**
- Primary keys: `id`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified`

**[survey](https://api.qualtrics.com/9d0928392673d-get-survey)** *(child of surveys)*
- Primary keys: `SurveyID`
- Replication strategy: FULL_TABLE

**[survey_definitions](https://developer-docs.qualtrics.com/docs/public-api/surveyDefinitions/get-survey/#)** *(child of surveys)*
- Endpoint: `GET /survey-definitions/{surveyId}`
- Primary key: `SurveyID`
- Replication strategy: INCREMENTAL
- Replication key: `LastModified` (from the survey-definition response)
- One row per survey, including the complete definition payload.
- Parent survey `lastModified` controls which surveys are revisited; the definition's `LastModified` is used as this stream's replication bookmark.

**[survey_questions](https://developer-docs.qualtrics.com/docs/public-api/surveyDefinitions/get-questions/)** *(child of surveys)*
- Endpoint: `GET /survey-definitions/{surveyId}/questions`
- Primary keys: `survey_id`, `QuestionID`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified` (inherited from the parent survey)
- One row per question, including questions in the survey's Trash block.

**[survey_flows](https://developer-docs.qualtrics.com/docs/public-api/surveyDefinitions/get-flow/)** *(child of surveys)*
- Endpoint: `GET /survey-definitions/{surveyId}/flow`
- Primary key: `survey_id`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified` (inherited from the parent survey)
- One row per survey with the complete flow payload.

**[survey_quotas](https://api.qualtrics.com/371bb797b85f7-get-survey-quotas)** *(child of surveys)*
- Primary keys: `quotaId`
- Replication strategy: FULL_TABLE

**[survey_response_export](https://api.qualtrics.com/6b00592b9c013-start-response-export)** *(child of surveys — one stream per survey)*
- Primary keys: `responseId`
- Replication strategy: INCREMENTAL
- Replication key: `recordedDate`

**survey_versions** *(child of surveys)*
- Endpoint: `GET /survey-definitions/{surveyId}/versions`
- Primary keys: `surveyID`, `versionID`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified` (inherited from the parent survey)
- Version fields are flattened from each element's `metadata`; `creationDate` is a date-time.

**survey_options** *(child of surveys)*
- Endpoint: `GET /survey-definitions/{surveyId}/options`
- Primary key: `survey_id`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified` (inherited from the parent survey)
- One row per survey with the complete response in `options`, a nested object preserving
  survey-specific keys and native JSON values, including nulls and nested objects.

**survey_languages** *(child of surveys)*
- Endpoint: `GET /surveys/{surveyId}/languages`
- Primary keys: `survey_id`, `language_code`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified` (inherited from the parent survey)
- One row per code in `result.AvailableLanguages`.

**survey_translations** *(child of survey_languages)*
- Endpoint: `GET /surveys/{surveyId}/translations/{languageCode}`
- Primary keys: `survey_id`, `language_code`, `element_id`
- Replication strategy: INCREMENTAL
- Replication key: `lastModified` (passed through survey_languages from the survey)
- One row per translation element, with its text in `value`.
- Selecting translations automatically traverses surveys and languages, even when those
  streams are not selected for output.

Each survey child record carries the survey's `lastModified`, and each stream maintains
its own bookmark.
Changes are detected through the parent survey's modification timestamp, not separate
timestamps supplied by these endpoints.
When definitions, questions, or flows are selected, survey traversal starts at the earliest
bookmark among `surveys` and those selected detail streams. A detail stream with no bookmark
automatically backfills from `start_date`, even when `surveys` already has a newer bookmark.
Each detail stream uses its own starting bookmark; historical backfill does not replay
parent records or unrelated child streams. Set `start_date` early enough for the backfill.
Bookmarks commit only after the entire traversal succeeds. Missing or malformed detail
responses fail the traversal; an explicit empty questions list is valid. A failed traversal
is replayed on the next run, so records already emitted may be emitted again.
If an earlier version missed records, clear the affected detail stream's bookmark to
backfill it; resetting the `surveys` bookmark is not necessary for these three streams.

Re-run discovery to refresh replication metadata. Other survey child streams still follow
the parent's incremental filter. When adding versions, options, languages, or translations
to a pipeline with existing bookmarks, clear the bookmarks for the streams being backfilled
and all their ancestors, or run a separate initial sync with fresh state.
For translations, clear `survey_translations`, `survey_languages`, and `surveys` bookmarks.

### Test Results

Latest local unit-test run:

```text
Command: python3 -m pytest -q tests/unittests
Result: 622 passed, 2 subtests passed
```

Branch-aware coverage gate:

```text
coverage run --branch -m pytest tests/unittests
coverage report -m --fail-under=99
```

Targeted mutation testing (behavior strength checks):

```text
./scripts/run_mutation_tests.sh
```

This mutation run focuses on:

- `tap_qualtrics/client.py`
- `tap_qualtrics/streams/abstracts.py`
- `tap_qualtrics/sync.py` (bookmark/sync progression logic)

### Live tap-tester Stream Selection

`tests/base.py` defines tier membership, CircleCI shard groups, and account
exclusions. Each live suite uses the selected tier/shard and its own
`streams_to_test()` implementation; there is no shared representative-stream
policy. Bookmark, interrupted-sync, and pagination checks explicitly skip shards
that do not contain their required representatives.

| Suite | Coverage policy |
| --- | --- |
| Discovery | Every stream in the existing tier/shard; unchanged. |
| All fields | Every stream in the existing tier/shard; distinct schemas are not interchangeable. |
| Automatic fields | Every selected stream except `tickets`. |
| Bookmark | Two syncs of selected `mailing_lists`, requiring data in the first sync. |
| Interrupted sync | `surveys` and `mailing_lists` together, with interrupted bookmarks seeded at the test start date. Other shards skip this suite. |
| Pagination | Selected `libraries`, `surveys`, and `mailing_lists`. Page size is 1. Under-seeded streams or endpoints ignoring the requested size are logged, while at least one selected stream must exercise multiple pages. Request counts include only sync logs and require an actual continuation with empty parameters (`params={}`). Duplicate-record assertions remain required. |
| Start date | Every selected stream whose expected replication method is `INCREMENTAL`. |
| Contract consistency | All tap registry streams, schema files, and `get_schemas()` output; never sampled or excluded. These offline tests live in `tests/unittests/test_stream_contract_consistency.py` and run in the quality job's tap environment. Offline replay and live schema-contract selections are unchanged. |

The recorded output contains three `libraries` and three `mailing_lists` records,
but only one `users` and one `groups` record. PR coverage now includes `libraries`.
PR core covers `users`, `groups`, `surveys`, and `libraries`, preserving incremental
coverage for start-date and negative-config checks. PR stateful also includes
`surveys` alongside `mailing_lists`. Nightly core includes `libraries` (moved from
nightly catalog), so both core and stateful checks have seeded pagination candidates.
Uncached discovery still probes API access and builds dynamic export schemas.
Live checks still require suitably seeded data, including enough records to
exercise pagination. Dynamic export catalog names and account permissions must
match the existing integration expectations.

Start-date checks use stable three-day/one-day boundaries for each test instance.
Successful empty syncs are permitted in those windows; a test with no data in
either window is explicitly skipped, rather than reported as passing.
Nonzero tap/target exit codes and malformed emitted records still fail.

Negative auth/config tests apply overrides on the concrete test subclass and
preserve removed or invalid configuration values in both property getter modes.
They require a backend failure and the expected tap diagnostic from captured logs;
a generic orchestration error alone does not satisfy the assertion.

Unit tests check the tap's own functions and resources, not tap-tester suite
selection, config plumbing, or CI matrix generation. Live integration checks
remain in the top-level `tests` directory.

### Job-local Discovery Cache

CircleCI runs tap-tester through `tests/discovery_cache_wrapper.py`, without
changing the installed tap or tap-tester. The wrapper caches successful discovery
catalogs in a private temporary directory for the current integration job.
Identical configurations reuse the catalog even if the config file path or JSON
formatting changes. Changed credentials, start dates, page sizes, or other config
values get separate entries. Failed discovery is never cached, so negative tests
still execute against their modified configuration.

Syncs and checks without `--discover` always run the real tap. Connection IDs,
bookmark state, and field selection remain under tap-tester's control; only the
raw discovery output is reused. Logs report `DISCOVERY_CACHE hit` or `miss`, and
uncached tap diagnostics remain streamed to CI. Catalogs remain a snapshot:
provider-side schema or permission changes during a job are not rechecked for
an identical configuration. No cache is shared across CircleCI jobs.

For local use, make the wrapper executable and set
`TAP_QUALTRICS_REAL_TAP_PATH` to the real tap executable and
`TAP_QUALTRICS_DISCOVERY_CACHE_DIR` to a new private temporary directory. Pass the
wrapper's path to `run-test --tap=...`; `run-test` sets `STITCH_TAP_PATH` itself.
Do not point the real-tap variable back at the wrapper.

Wrapper checks live outside `tests/unittests` and run separately, without API
credentials:

```text
python -m unittest discover -s tests/wrapper_checks -p test_discovery_cache_wrapper.py
```

Generate the coverage report with:

```text
python scripts/generate_stream_test_matrix.py
```

Suite columns show nightly coverage across all shards; intersect with
`in_pr_tier` for PR coverage.

### Stream Contract Tests (Recorded API Fixtures)

The repository includes contract tests that replay sanitized, recorded Qualtrics API
responses through the real discovery + `sync()` flow.

Record fixtures from live API:

```text
python scripts/record_contract_fixtures.py --config ./config.json
```

Replay recorded fixtures offline (no live API required):

```text
python -m pytest tests/contracts/test_stream_contract_replay.py -q
```

Enforce fixture coverage for all static streams in registry:

```text
ENFORCE_CONTRACT_FIXTURE_COVERAGE=1 python -m pytest tests/contracts/test_stream_contract_replay.py -q
```

Nightly live schema compatibility check (live credentials required):

```text
QUALTRICS_CONTRACT_CONFIG=./config.json python -m pytest tests/contracts/test_live_schema_contract.py -q -m live_contract
```

Optional stream subset for live checks:

```text
QUALTRICS_LIVE_CONTRACT_STREAMS=surveys,users,mailing_lists
```

### Dynamic Export Discovery

The tap includes export-based streams whose schema is not fixed ahead of time. In particular:

- `survey_response_export`
- `audit_export`

These streams are dynamic because each survey or event type can return a different payload shape. During discovery, the tap does not use a static schema file. Instead, it performs the following flow for each parent resource:

1. Lists the available parent objects (surveys or audit event types).
2. Creates an async export job with a `POST` request.
3. Polls the job status until it completes.
4. Downloads the generated export file.
5. Parses a sample payload and infers the schema.
6. Builds a dynamic catalog entry such as `survey_response_export__<survey_id>` or `audit_export__<event_name>`.

This is required for dynamic polling APIs where the schema is only known after data is fetched. Without creating a sample export and inspecting the returned records, the tap cannot infer the correct field structure for each survey or event type.

## Limitations

- Request safety
    - `data_center` must be a single DNS label such as `sjc1`, not a hostname or URL.
    - Authenticated API, pagination, and download URLs must use HTTPS on the configured
      `<data_center>.qualtrics.com` origin (default port or port 443).
    - OAuth and API redirects are rejected rather than followed. Repeated pagination
      URLs fail the sync explicitly instead of looping indefinitely.

- Discovery-side impact
    - Each discovery run creates real export jobs against Qualtrics, consuming API quota, creating account-side artifacts, and adding latency.
    - The tap limits this impact by using small sample exports where supported, capping worker concurrency, and deduplicating parent resources so the same survey or event type does not spawn duplicate jobs in one run.
    - Survey response export discovery lists all surveys, then logs the total unique survey count and page count before starting export workers. It attempts one sample export per unique survey, with at most four concurrent workers and 50 records per sample; retries can create additional jobs.
    - There is no total survey ceiling. Large accounts create more provider-side jobs and take longer to discover. Qualtrics has no documented cancel/delete endpoint for these jobs.

- Dynamic, discovery-time catalog
    - Catalog entries are generated only from what discovery actually finds, not from a static list of all possible objects.
    - A survey or audit event type with no records at discovery time is skipped entirely; no catalog entry is created for it.
    - As a result, new survey data or event activity that appears later will not be selectable or syncable until discovery is re-run and produces a fresh catalog entry.


### Distributions

**[distributions](https://api.qualtrics.com/234bb6b16cf6d-list-distributions)** *(child of surveys)*
- Primary keys: `id`
- Replication strategy: INCREMENTAL
- Replication key: `modifiedDate`

**[distribution_history](https://api.qualtrics.com/8840efb2c71a8-list-distribution-history)** *(child of distributions)*
- Primary keys: `distributionId`, `contactId`
- Replication strategy: FULL_TABLE

**[distribution_links](https://api.qualtrics.com/437447486af95-list-distribution-links)** *(child of distributions)*
- Primary keys: `contactId`, `link`
- Replication strategy: FULL_TABLE

**[sms_distributions](https://api.qualtrics.com/2c09bb20f50cc-list-sms-distribution)** *(child of surveys)*
- Primary keys: `id`
- Replication strategy: INCREMENTAL
- Replication key: `sendDate`

**[whatsapp_distributions](https://api.qualtrics.com/29bef98fe59cd-list-whats-app-distribution)** *(child of surveys)*
- Primary keys: `id`
- Replication strategy: FULL_TABLE

### Tickets

**[tickets](https://api.qualtrics.com/5ba3b0d2c0dda-retrieve-tickets-for-account)**
- Primary keys: `key`
- Replication strategy: FULL_TABLE

**[ticket_groups](https://api.qualtrics.com/c6b7e8f09506f-get-list-of-groups)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[ticket_teams](https://api.qualtrics.com/c37a403d80f13-get-list-of-ticket-teams)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[ticket_statuses](https://api.qualtrics.com/21bcbced156e1-set-statuses)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[ticket_retrieve_events](https://api.qualtrics.com/fd540196c20f7-retrieve-events-for-a-ticket)** *(child of tickets)*
- Primary keys: `ticketId`
- Replication strategy: FULL_TABLE

**[ticket_root_causes](https://api.qualtrics.com/a8894451706f0-retrieve-root-causes-for-a-ticket)** *(child of tickets)*
- Primary keys: `ticketId`
- Replication strategy: FULL_TABLE

### Miscellaneous

**[event_subscriptions](https://api.qualtrics.com/9bf03a83945b9-list-subscriptions)**
- Primary keys: `id`
- Replication strategy: FULL_TABLE

**[erasure_requests](https://api.qualtrics.com/1327c91f8a5a4-list-requests)**
- Primary keys: `id`
- Replication strategy: INCREMENTAL
- Replication key: `updated`

---

## Authentication

The tap uses OAuth2 Client Credentials flow. Add the following to your `config.json`:

```json
{
    "client_id": "your_client_id",
    "client_secret": "your_client_secret",
    "data_center": "sjc1",
    "start_date": "2024-01-01T00:00:00Z"
}
```

## Quick Start

1. **Install**

    ```bash
    virtualenv -p python3 venv
    source venv/bin/activate
    pip install -e .
    ```

2. **Create `config.json`**

    ```json
    {
        "client_id": "your_client_id",
        "client_secret": "your_client_secret",
        "data_center": "sjc1",
        "start_date": "2024-01-01T00:00:00Z"
    }
    ```

3. **Discovery**

    ```bash
    tap-qualtrics --config config.json --discover > catalog.json
    ```

4. **Sync**

    ```bash
    tap-qualtrics --config config.json --catalog catalog.json > output.json
    ```

5. **Sync with state**

    ```bash
    tap-qualtrics --config config.json --catalog catalog.json --state state.json > output.json
    ```

---

Copyright &copy; 2019 Stitch
