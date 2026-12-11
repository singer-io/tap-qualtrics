# Changelog

## 1.0.4
  * Preserve `directories_contacts.embeddedData`, including null field values. Existing connections must rerun discovery to receive the field.
  * Sync `survey_response_export`, `distributions`, `sms_distributions`, and `whatsapp_distributions` for every survey on every run, not only surveys edited since the `surveys` bookmark. New responses and distributions do not change a survey's `lastModified`, so these streams previously stopped receiving data after the first run for unedited surveys.
  * Bookmark `distributions`, `sms_distributions`, and `whatsapp_distributions` per survey, so a newer record in one survey does not hide new records in another. Surveys without a per-survey bookmark backfill once from `start_date`. `distribution_history` and `distribution_links` emit rows for every distribution that `distributions` emits, instead of re-filtering against their own stream-wide bookmarks.
  * Skip a survey, with a warning, when its distribution listing returns 404, 400 `GD_2.0` ("Survey not found"), or 401 `SL_6` (no permission for SMS distributions). Its bookmark is unchanged and the run continues. Other API errors, and errors from `distribution_history` or `distribution_links`, still fail the sync.
  * Include the Qualtrics error message, error code, request path, and request ID in API error messages.
  * Add `Triggers` and `OutcomeActions` to the `survey_definitions` schema, so they are discovered as selectable columns. Existing connections must rerun discovery to receive them.

## 1.0.3
  * Preserve survey response answer fields and their native JSON values, including fields absent from discovery samples.
  * Preserve `displayedFields` when it is absent or null in the discovery sample.[#8](https://github.com/singer-io/tap-qualtrics/pull/8)

## 1.0.2
  * Add incremental `survey_definitions`, `survey_questions`, and `survey_flows` streams.
  * Preserve object-valued question `Randomization` fields without converting them to strings.
  * Automatically backfill newly selected or lagging survey detail streams without replaying historical records in `surveys` or unrelated child streams.
  * Validate survey detail response shapes and commit survey traversal bookmarks only after all selected children succeed.
  * Compare incremental timestamps chronologically, including fractional seconds and equivalent timezone offsets.[#6](https://github.com/singer-io/tap-qualtrics/pull/6)

## 1.0.1
  *`survey_response_export` discovery: follow `GET /surveys` pagination (`result.nextPage`) so every survey the account can see is considered for a dataset, not only the first page of 100. Discovery now fails with an explicit error, instead of returning a partial catalog, if a `nextPage` URL repeats, if three consecutive pages return no new survey IDs while still reporting more pages, if `nextPage` is not a URL string, or if a page after the first returns 403. If the first page returns 403, discovery still logs a warning and returns no `survey_response_export` streams. Discovery now creates one sample export job per survey, so large accounts take longer and create more provider-side jobs [#5](https://github.com/singer-io/tap-qualtrics/pull/5)

## 1.0.0
  * Validate Qualtrics request origins, reject redirects, and detect pagination cycles.
  * Add incremental survey versions, options, languages and translations streams.[#4](https://github.com/singer-io/tap-qualtrics/pull/4)

## 0.0.2
  * Allow null `embeddedData` values in the distributions schema.

## 0.0.1
  * Initial Commit