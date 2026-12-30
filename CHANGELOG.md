# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

The changelog for SDK version 0.x.x can be found [here](https://github.com/cognitedata/cognite-sdk-python/blob/0.13/CHANGELOG.md).

For users wanting to upgrade major version, a migration guide can be found [here](MIGRATION_GUIDE.md).

As of 2025-08-29, changes are grouped as follows
- ✨ Features: New features or additions to existing features.
- 🐛 Bug Fixes: Bug fixes.
- ⚡ Improvements: Transparent changes, e.g. better performance.
- 📦 Dependencies: Dependency updates and changes.

## [8.29.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.28.0...v8.29.0) (2026-12-30)


### Features

* **Data Products:** add data classes for Data Product versions ([#2988](https://github.com/cognitedata/cognite-sdk-python/issues/2988)) ([b7a5a07](https://github.com/cognitedata/cognite-sdk-python/commit/b7a5a07f7a06843b2cb8b04e027c7e7ddcdbf6b8))
* **integrations:** Add Integration Config sub-resource ([#2830](https://github.com/cognitedata/cognite-sdk-python/issues/2830)) ([5fb2816](https://github.com/cognitedata/cognite-sdk-python/commit/5fb28162f965d36cfa6e65397961f377d633711c))
* **raw:** create and list databases in a data domain (alpha) ([#2983](https://github.com/cognitedata/cognite-sdk-python/issues/2983)) ([0ccffa4](https://github.com/cognitedata/cognite-sdk-python/commit/0ccffa456936337c64d006f001d15058e6874b1f))
* **transformation:** Adding data domain external id in the transformation apis ([#2872](https://github.com/cognitedata/cognite-sdk-python/issues/2872)) ([aa58f93](https://github.com/cognitedata/cognite-sdk-python/commit/aa58f9362de897dfa18e98cf4caf8017120fc280))
* **transformations:** data domains for external data sources ([#2999](https://github.com/cognitedata/cognite-sdk-python/issues/2999)) ([85072e9](https://github.com/cognitedata/cognite-sdk-python/commit/85072e9391ab29e48c9ff171ca384d2c7aa32510))


### Bug Fixes

* **transformation:** unset the UNGOVERNED data domain in as_write ([#2998](https://github.com/cognitedata/cognite-sdk-python/issues/2998)) ([b265211](https://github.com/cognitedata/cognite-sdk-python/commit/b2652113d31e9931c46a0e77380f826119133fa9))
* **workflows:** make reason optional in executions.cancel ([#3008](https://github.com/cognitedata/cognite-sdk-python/issues/3008)) ([fb22d69](https://github.com/cognitedata/cognite-sdk-python/commit/fb22d69c37547113e875372ebeefca0f5e2a860c))

## [8.28.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.27.0...v8.28.0) (2026-12-14)


### Features

* **ai:** add forecast_dataframe and impute_dataframe ([#2876](https://github.com/cognitedata/cognite-sdk-python/issues/2876)) ([cd97385](https://github.com/cognitedata/cognite-sdk-python/commit/cd97385c21286c472a927fbfe1bb8927f212b579))
* **capabilities:** add missing ACLs and integration scopes ([#2971](https://github.com/cognitedata/cognite-sdk-python/issues/2971)) ([013deaa](https://github.com/cognitedata/cognite-sdk-python/commit/013deaafa5d50f4d0be3da61d0d948f98b5726b6))
* **data modeling:** support partial responses from /sync (`allow_partial_response`) ([#2974](https://github.com/cognitedata/cognite-sdk-python/issues/2974)) ([e3f8c95](https://github.com/cognitedata/cognite-sdk-python/commit/e3f8c95b7e2c6e7c864ca001ca7235019b9a9302))
* **Data Products:** Add data classes for data products ([#2985](https://github.com/cognitedata/cognite-sdk-python/issues/2985)) ([a987a6a](https://github.com/cognitedata/cognite-sdk-python/commit/a987a6a1f0ae2e05448e0a93518680c4cacc067e))
* **Data Products:** add the Data Products API ([#2986](https://github.com/cognitedata/cognite-sdk-python/issues/2986)) ([eeb627b](https://github.com/cognitedata/cognite-sdk-python/commit/eeb627b7cc7d748d619087560e21f9a0149130dd))
* **Datapoints:** Deprecate timezone-naive index in `insert_dataframe` ([#2960](https://github.com/cognitedata/cognite-sdk-python/issues/2960)) ([4921915](https://github.com/cognitedata/cognite-sdk-python/commit/492191565725dbfcc048f4e1fe59bd5dcfe1b73d))
* **functions:** retrieve multiple function calls, and ignore_unknown_ids on delete ([#2968](https://github.com/cognitedata/cognite-sdk-python/issues/2968)) ([fc43523](https://github.com/cognitedata/cognite-sdk-python/commit/fc43523d335442e24fd6e40dd5ef67afd478fad3))
* **workflows:** send forceRerun on data-aware workflow runs ([#2953](https://github.com/cognitedata/cognite-sdk-python/issues/2953)) ([fd26dc5](https://github.com/cognitedata/cognite-sdk-python/commit/fd26dc54e7077273459ebdcc1468fdbecd83108e))


### Bug Fixes

* **3d:** make `list_ancestor_nodes` return ancestors (not descendants...) ([#2965](https://github.com/cognitedata/cognite-sdk-python/issues/2965)) ([fa4659b](https://github.com/cognitedata/cognite-sdk-python/commit/fa4659b817cc6d9cf70e1e55144b8d4e1c058bc4))
* **diagrams:** stop detect from sending every file in each job, and handle Timeout status ([#2964](https://github.com/cognitedata/cognite-sdk-python/issues/2964)) ([d280111](https://github.com/cognitedata/cognite-sdk-python/commit/d2801116b73615cbe4145a36550870f1700297e9))
* **extraction pipelines:** return all config revisions in `config.list` ([#2973](https://github.com/cognitedata/cognite-sdk-python/issues/2973)) ([e3d0c5c](https://github.com/cognitedata/cognite-sdk-python/commit/e3d0c5c0308bab8f7c107ca42af276120678bcd1))
* **Files:** resend the full upload body when retrying a failed request ([#2996](https://github.com/cognitedata/cognite-sdk-python/issues/2996)) ([b182471](https://github.com/cognitedata/cognite-sdk-python/commit/b182471ed15da8dec33f03def3192e52fbcc587c))
* **hosted extractors:** fix KeyError when loading sources and mappings ([#2966](https://github.com/cognitedata/cognite-sdk-python/issues/2966)) ([1fda1af](https://github.com/cognitedata/cognite-sdk-python/commit/1fda1afcfe0823d5fd7677431c4ab5860137ba23))
* split requests to stay within API batch limits ([#2967](https://github.com/cognitedata/cognite-sdk-python/issues/2967)) ([4edabe2](https://github.com/cognitedata/cognite-sdk-python/commit/4edabe230615c8b5afe3d877408acf7d47ad6098))
* stop the SDK from triggering its own DeprecationWarnings ([#2972](https://github.com/cognitedata/cognite-sdk-python/issues/2972)) ([4805208](https://github.com/cognitedata/cognite-sdk-python/commit/48052087de35094080e50312aee730634b2f4187))
* **transformations:** fix `schema.retrieve` for sequence rows and data modeling destinations ([#2970](https://github.com/cognitedata/cognite-sdk-python/issues/2970)) ([d2f03c4](https://github.com/cognitedata/cognite-sdk-python/commit/d2f03c42044425b9b99adb6a69176f7bd5663fc0))
* **workflows:** correct TaskStatus values ([#2969](https://github.com/cognitedata/cognite-sdk-python/issues/2969)) ([4a7364c](https://github.com/cognitedata/cognite-sdk-python/commit/4a7364c62a0f601117e0d0af2c21707b983c07d8))

## [8.27.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.26.0...v8.27.0) (2026-12-02)


### Features

* drop support for Python 3.10 ([#2947](https://github.com/cognitedata/cognite-sdk-python/issues/2947)) ([40509d0](https://github.com/cognitedata/cognite-sdk-python/commit/40509d0f49c64b75f51330abd4bb41383b78bec5))
* **Function Schedules API:** delete multiple support ([#2949](https://github.com/cognitedata/cognite-sdk-python/issues/2949)) ([bdc0f08](https://github.com/cognitedata/cognite-sdk-python/commit/bdc0f0870b5ec397b1aab7565b3c19ca8337784c))
* **transformations:** Promoted some transformations external data library methods from alpha to beta maturity ([#2934](https://github.com/cognitedata/cognite-sdk-python/issues/2934)) ([c5f6a7e](https://github.com/cognitedata/cognite-sdk-python/commit/c5f6a7e7256b829b536254b89757a5e288d833b6))


### Bug Fixes

* **datapoints:** don't silently truncate results when the read semaphore is saturated ([#2955](https://github.com/cognitedata/cognite-sdk-python/issues/2955)) ([52c07d6](https://github.com/cognitedata/cognite-sdk-python/commit/52c07d671bc2a96b773da14945b230d2de7b6da5))

## [8.26.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.25.0...v8.26.0) (2026-11-30)


### Features

* **agents:** support retention policy and tool confirmation mode in agent chat ([#2939](https://github.com/cognitedata/cognite-sdk-python/issues/2939)) ([15fb3bf](https://github.com/cognitedata/cognite-sdk-python/commit/15fb3bfc469a384c0466457e86edd5dc490de394))
* **Projects API:** add Projects API with `list` and `current` methods ([#2945](https://github.com/cognitedata/cognite-sdk-python/issues/2945)) ([9d23ac0](https://github.com/cognitedata/cognite-sdk-python/commit/9d23ac09ee32b49f992e955069cf83d5564fc950))
* **records:** mark Records, Streams and Views for Records as stable in the SDK ([#2902](https://github.com/cognitedata/cognite-sdk-python/issues/2902)) ([0678bf5](https://github.com/cognitedata/cognite-sdk-python/commit/0678bf5d984f486940b7b0b7cbc30f438ee120f5))


### Bug Fixes

* **string datapoints:** aggregate string dps now distinguish missing from empty string ([#2936](https://github.com/cognitedata/cognite-sdk-python/issues/2936)) ([8542b7f](https://github.com/cognitedata/cognite-sdk-python/commit/8542b7f22744e93660fde0a495e6963be01bfdd5))


### Performance Improvements

* **datapoints insert:** Unify datapoints insert methods to protobuf only ([#2943](https://github.com/cognitedata/cognite-sdk-python/issues/2943)) ([e08d5a3](https://github.com/cognitedata/cognite-sdk-python/commit/e08d5a315521d1f6a493cd5c351ff3d2cbfc6f54))

## [8.25.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.24.0...v8.25.0) (2026-11-13)


### Features

* **ai:** add time series forecasting and imputation with client.ai.time_series ([#2875](https://github.com/cognitedata/cognite-sdk-python/issues/2875)) ([4838984](https://github.com/cognitedata/cognite-sdk-python/commit/483898496dd37a5931b57ee36d435409e8e7a43c))
* **streams:** stop sending alpha cdf-version header for streams and stream templates ([#2931](https://github.com/cognitedata/cognite-sdk-python/issues/2931)) ([c9239bf](https://github.com/cognitedata/cognite-sdk-python/commit/c9239bf51c1227682b06cd7affe19fa5d3bd1aab))


### Bug Fixes

* **functions:** handle call log entries without a message ([#2933](https://github.com/cognitedata/cognite-sdk-python/issues/2933)) ([8508fab](https://github.com/cognitedata/cognite-sdk-python/commit/8508fab41e169935606af286320474babfee7f41))
* **records:** reject two lower or two upper bounds in TimeRange ([#2752](https://github.com/cognitedata/cognite-sdk-python/issues/2752)) ([565238e](https://github.com/cognitedata/cognite-sdk-python/commit/565238e261c648aee2f0ce52f421ddeceb71d243))

## [8.24.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.23.0...v8.24.0) (2026-11-11)


### Features

* **ai:** add data classes for time series forecasting and imputation ([#2873](https://github.com/cognitedata/cognite-sdk-python/issues/2873)) ([e1ca668](https://github.com/cognitedata/cognite-sdk-python/commit/e1ca6681f9cd58675291978c446ff2bdf16cacaa))
* **exceptions:** Add timestamp to the string representations of exceptions ([#2929](https://github.com/cognitedata/cognite-sdk-python/issues/2929)) ([8269018](https://github.com/cognitedata/cognite-sdk-python/commit/8269018f15cf8d01918857fba770beb8411dd018))
* **streams:** expose maxUniquePropertiesWithData & consumption ([#2919](https://github.com/cognitedata/cognite-sdk-python/issues/2919)) ([a63c036](https://github.com/cognitedata/cognite-sdk-python/commit/a63c036a33925e8994476aceb4dd1faf68bfb303))
* **string datapoints:** Add support for aggregate string datapoints ([#2926](https://github.com/cognitedata/cognite-sdk-python/issues/2926)) ([15faf86](https://github.com/cognitedata/cognite-sdk-python/commit/15faf86a152a2e6aa9e93ee2e328803d2e3fc8e1))
* **transformations:** Added rotate keys api endpoint support in sdk ([#2921](https://github.com/cognitedata/cognite-sdk-python/issues/2921)) ([dd77f4c](https://github.com/cognitedata/cognite-sdk-python/commit/dd77f4cb65920cadf402f67d55dd5c5c71ebc23e))
* **transformations:** Added sdk changes for connecting to new external data source apis ([#2895](https://github.com/cognitedata/cognite-sdk-python/issues/2895)) ([d7f60c1](https://github.com/cognitedata/cognite-sdk-python/commit/d7f60c10c2e3157ea5ca77e8dbc0134adf2b6d91))


### Bug Fixes

* **datapoints:** keep numeric-looking strings as strings in DatapointsArray.load ([#2927](https://github.com/cognitedata/cognite-sdk-python/issues/2927)) ([7cf8dbf](https://github.com/cognitedata/cognite-sdk-python/commit/7cf8dbfbec31e8ca0d6d818b0d28f83193780f01))
* release pooled connections for failed streamed requests ([#2916](https://github.com/cognitedata/cognite-sdk-python/issues/2916)) ([cf657ce](https://github.com/cognitedata/cognite-sdk-python/commit/cf657cefabcc3dd611e722a6494af457f5c3d028))

## [8.23.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.22.0...v8.23.0) (2026-11-02)


### Features

* **Asset-centric APIs:** Add deprecation warnings for classic endpoints ([#2910](https://github.com/cognitedata/cognite-sdk-python/issues/2910)) ([274c190](https://github.com/cognitedata/cognite-sdk-python/commit/274c1902db3641ffc01f6bbf2f82e6ddf30b0b32))
* **integrations:** Add Integration Tasks sub-resource ([#2829](https://github.com/cognitedata/cognite-sdk-python/issues/2829)) ([e8665ef](https://github.com/cognitedata/cognite-sdk-python/commit/e8665eff8b36aaf486a2fb4ef9409b56c4e4ce4f))
* **records:** list templates ([#2901](https://github.com/cognitedata/cognite-sdk-python/issues/2901)) ([673a573](https://github.com/cognitedata/cognite-sdk-python/commit/673a573e305fc2f58e696193cde7f011ab34215a))
* **records:** serialize datetime and direct relation values like instances ([#2908](https://github.com/cognitedata/cognite-sdk-python/issues/2908)) ([593470f](https://github.com/cognitedata/cognite-sdk-python/commit/593470f5a32c9f0d80174b8075ae469e63e99bed))
* **records:** support target_units in filter ([#2907](https://github.com/cognitedata/cognite-sdk-python/issues/2907)) ([354869a](https://github.com/cognitedata/cognite-sdk-python/commit/354869a704ebed6a682e5998edd0b91eec6b5624))
* **time series:** support gap filling in aggregate datapoint queries ([#2882](https://github.com/cognitedata/cognite-sdk-python/issues/2882)) ([ed7e303](https://github.com/cognitedata/cognite-sdk-python/commit/ed7e3035261dbfdb0957b1d9b029f4e4148b9f5f))
* **transformation:** Deprecation warning transformation credentials ([#2897](https://github.com/cognitedata/cognite-sdk-python/issues/2897)) ([99d25d4](https://github.com/cognitedata/cognite-sdk-python/commit/99d25d4a231af21757919cc40ceffaf5f233e781))
* **transformations:** Added data classes for snowflake zero copy connector APIs ([#2887](https://github.com/cognitedata/cognite-sdk-python/issues/2887)) ([f58cdec](https://github.com/cognitedata/cognite-sdk-python/commit/f58cdecc17b5a0cca3ca56e761a4c1b6b94f2b82))


### Bug Fixes

* **datapoints:** send includeStatus in chunking fetcher's first request for aggregates ([#2899](https://github.com/cognitedata/cognite-sdk-python/issues/2899)) ([f876282](https://github.com/cognitedata/cognite-sdk-python/commit/f876282617814174dc745c7880092ae52dcb8add))
* **functions:** remove py310 from RunTime and docs ([#2726](https://github.com/cognitedata/cognite-sdk-python/issues/2726)) ([7c4cf79](https://github.com/cognitedata/cognite-sdk-python/commit/7c4cf79b821232af5b56f82cb2e692c3943d7e16))

## [8.22.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.21.0...v8.22.0) (2026-10-15)


### Features

* **agents:** support userSession actions in agent chat ([#2883](https://github.com/cognitedata/cognite-sdk-python/issues/2883)) ([0a86981](https://github.com/cognitedata/cognite-sdk-python/commit/0a8698111ef8ae4885751e220c7669e39aae4ef8))


### Bug Fixes

* **PrincipalsAPI:** pick CogIdP auth URL from org prefix, fix sync-client deadlock ([#2894](https://github.com/cognitedata/cognite-sdk-python/issues/2894)) ([33fe33a](https://github.com/cognitedata/cognite-sdk-python/commit/33fe33a9dbb33017fe0556aaa1d1207503faf8a7))

## [8.21.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.20.0...v8.21.0) (2026-10-13)


### Features

* **integrations:** Add Integration Errors sub-resource ([#2828](https://github.com/cognitedata/cognite-sdk-python/issues/2828)) ([c96adef](https://github.com/cognitedata/cognite-sdk-python/commit/c96adef344df74249840446eb4c3076b676b23c2))
* **records:** support views as record sources and in property references ([#2801](https://github.com/cognitedata/cognite-sdk-python/issues/2801)) ([7618c63](https://github.com/cognitedata/cognite-sdk-python/commit/7618c6351e62e3cd642f1f2f928745509ddc24a1))
* **time series:** Add `time_series_type` helper param to `data_modeling.time_series.list` (DM-4186) ([#2870](https://github.com/cognitedata/cognite-sdk-python/issues/2870)) ([8be0298](https://github.com/cognitedata/cognite-sdk-python/commit/8be0298f97f83c79415c62da69ff91e246528aa9))


### Bug Fixes

* handle empty unique aggregation buckets ([#2891](https://github.com/cognitedata/cognite-sdk-python/issues/2891)) ([9a6a5c9](https://github.com/cognitedata/cognite-sdk-python/commit/9a6a5c90ffede4bf22a35a73d26af613c36a3a58))


### Dependencies

* remove  `authlib` dependency (DM-4209) ([#2892](https://github.com/cognitedata/cognite-sdk-python/issues/2892)) ([5ca8f95](https://github.com/cognitedata/cognite-sdk-python/commit/5ca8f953fd33b4411e334abf2292530e64b1af57))

## [8.20.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.19.0...v8.20.0) (2026-10-02)


### Features

* **time series:** accept `Datapoints`/`DatapointsArray` as datapoints in `insert_states` (DM-4187) ([#2871](https://github.com/cognitedata/cognite-sdk-python/issues/2871)) ([c3520ef](https://github.com/cognitedata/cognite-sdk-python/commit/c3520ef75e7365216f04d1a7b04a0022fdd6dec9))


### Bug Fixes

* remove UserWarning on non-standard base URLs (has become a common occurrence) ([#2867](https://github.com/cognitedata/cognite-sdk-python/issues/2867)) ([68f7a57](https://github.com/cognitedata/cognite-sdk-python/commit/68f7a571644c67843ff4f685018ac8180f05ab20))

## [8.19.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.18.0...v8.19.0) (2026-09-30)


### Features

* **ACL:** Add data products ACL ([#2857](https://github.com/cognitedata/cognite-sdk-python/issues/2857)) ([9ab774a](https://github.com/cognitedata/cognite-sdk-python/commit/9ab774a42fd5f1ee73ee7cee93d28b74eb2495c5))
* **integrations:** Add Integrations core CRUD (list/create/retrieve/update/delete) ([#2827](https://github.com/cognitedata/cognite-sdk-python/issues/2827)) ([3c44e4d](https://github.com/cognitedata/cognite-sdk-python/commit/3c44e4d5dcd948397370de7516cffe4cd6f1b225))
* **time series:** add state time series support to datapoint subscriptions (DM-4159) ([#2860](https://github.com/cognitedata/cognite-sdk-python/issues/2860)) ([006b670](https://github.com/cognitedata/cognite-sdk-python/commit/006b6706b43f411e2d689a889ca1de381c838b36))
* **time series:** add to_pandas()/retrieve_dataframe() support for state-only aggregates ([#2858](https://github.com/cognitedata/cognite-sdk-python/issues/2858)) ([51b6886](https://github.com/cognitedata/cognite-sdk-python/commit/51b6886cd1c5f6d05b1a5cd7506edecf3fbd1459))
* **time series:** Retrieve support for state-only aggregates `state_count`, `state_transitions`, `state_duration` (DM-4097) ([#2851](https://github.com/cognitedata/cognite-sdk-python/issues/2851)) ([d59a99e](https://github.com/cognitedata/cognite-sdk-python/commit/d59a99e19ba4ee468027ccd3688c29704b5977ae))
* **time series:** support state time series in `retrieve_latest` (DM-4156) ([#2859](https://github.com/cognitedata/cognite-sdk-python/issues/2859)) ([84adc60](https://github.com/cognitedata/cognite-sdk-python/commit/84adc604edb1907da4b1bc178df145940733c254))
* **workflows:** surface non-blocking function warnings on WorkflowVersion upsert ([#2863](https://github.com/cognitedata/cognite-sdk-python/issues/2863)) ([b9f08bf](https://github.com/cognitedata/cognite-sdk-python/commit/b9f08bffa69c39ec451d539de8cdc143e22d3b1a))


### Bug Fixes

* Ensure concurrent read operations use fail_fast mode ([#2861](https://github.com/cognitedata/cognite-sdk-python/issues/2861)) ([57ca30c](https://github.com/cognitedata/cognite-sdk-python/commit/57ca30c4707316ff028fa13d43daa68df7eadb86))

## [8.18.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.17.0...v8.18.0) (2026-09-23)


### Features

* **datapoints:** add timestamp_ms property to LatestDatapoint ([#2843](https://github.com/cognitedata/cognite-sdk-python/issues/2843)) ([402d537](https://github.com/cognitedata/cognite-sdk-python/commit/402d537c8a657f1e114ac8a62513c0316c1072e3))
* **state time series:** add retrieve_arrays and to_pandas support for state aggregate dps ([#2841](https://github.com/cognitedata/cognite-sdk-python/issues/2841)) ([2640f34](https://github.com/cognitedata/cognite-sdk-python/commit/2640f34c846d3adadac581f94d216221d4701d66))
* **state time series:** add to_pandas support for raw state datapoints (DatapointsArray) (DM-4093) ([#2840](https://github.com/cognitedata/cognite-sdk-python/issues/2840)) ([3afc8a1](https://github.com/cognitedata/cognite-sdk-python/commit/3afc8a177ed985a367f141aabb4a207cb9a3ab7b))


### Bug Fixes

* **credentials:** Store OAuth token cache securely instead of a predictable shared temp path ([#2845](https://github.com/cognitedata/cognite-sdk-python/issues/2845)) ([174e529](https://github.com/cognitedata/cognite-sdk-python/commit/174e529fdfe5192c70fda2831eb53d007d2710b7))
* **files:** prevent path traversal via file metadata directory in download() ([#2847](https://github.com/cognitedata/cognite-sdk-python/issues/2847)) ([011a4d4](https://github.com/cognitedata/cognite-sdk-python/commit/011a4d47222dc6311d1d015fa03c8600158cc921))
* **logging:** Redact all credential-carrying headers from logs (DM-4117, VULN-113) ([#2848](https://github.com/cognitedata/cognite-sdk-python/issues/2848)) ([400d173](https://github.com/cognitedata/cognite-sdk-python/commit/400d173890ad90d11687a46b5eabecd68c341cdf))

## [8.17.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.16.1...v8.17.0) (2026-09-15)


### Features

* **state time series:** add retrieve support for simple state aggregate datapoints (DM-4096) ([#2839](https://github.com/cognitedata/cognite-sdk-python/issues/2839)) ([d75ac85](https://github.com/cognitedata/cognite-sdk-python/commit/d75ac8542d52068fed15aa995f4c7263315eb069))
* **state time series:** add retrieve_arrays support for raw state datapoints ([#2812](https://github.com/cognitedata/cognite-sdk-python/issues/2812)) ([6bc589c](https://github.com/cognitedata/cognite-sdk-python/commit/6bc589cc949201fb9beed565e0e2bed0cb3d9264))


### Bug Fixes

* **logging:** Stop exposing credentials in debug logs and `str()` of data classes (DM-4118, VULN-112) ([#2842](https://github.com/cognitedata/cognite-sdk-python/issues/2842)) ([e93af64](https://github.com/cognitedata/cognite-sdk-python/commit/e93af64c407a3e9695fe60e2274d6709f8de75b0))
* **SyntheticTimeSeries:** Make synthetic time series more robust with special characters ([#2766](https://github.com/cognitedata/cognite-sdk-python/issues/2766)) ([21250c9](https://github.com/cognitedata/cognite-sdk-python/commit/21250c9bcad594d5c2d176a8f4f8727aa869ebdf))

## [8.16.1](https://github.com/cognitedata/cognite-sdk-python/compare/v8.16.0...v8.16.1) (2026-09-09)


### Bug Fixes

* Avoid throwing noisy warning in pyodide ([#2825](https://github.com/cognitedata/cognite-sdk-python/issues/2825)) ([3d091a6](https://github.com/cognitedata/cognite-sdk-python/commit/3d091a6af636d474f699e64695ba71f2c5281d27))

## [8.16.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.15.0...v8.16.0) (2026-09-08)


### Features

* **state time series:** add retrieve support for raw state datapoints ([#2807](https://github.com/cognitedata/cognite-sdk-python/issues/2807)) ([26efd9e](https://github.com/cognitedata/cognite-sdk-python/commit/26efd9e561b8e186d8c27f95a0a7c33aa909bb82))


### Dependencies

* **dependencies:** replace `httpx` with `httpx2` for the SDK HTTP client, including Pyodide support (DM-4106) ([#2818](https://github.com/cognitedata/cognite-sdk-python/issues/2818)) ([deecd07](https://github.com/cognitedata/cognite-sdk-python/commit/deecd076683df296160e64d5b3240b914c4d298a))


### Bug Fixes

* **ClientConfig:** Make API subversion mutable at runtime + easy to override per API class ([#2803](https://github.com/cognitedata/cognite-sdk-python/issues/2803)) ([ce1a1a6](https://github.com/cognitedata/cognite-sdk-python/commit/ce1a1a6f82b70ff287c1122d275f363f0aa30715))
* **config:** Deprecate `cdf_cluster` property; warn on overspecified `base_url`/`cluster` combo (DM-4104) ([#2814](https://github.com/cognitedata/cognite-sdk-python/issues/2814)) ([e5be404](https://github.com/cognitedata/cognite-sdk-python/commit/e5be4046cfcebc98830d4796a26d0fb4aee7ef70))
* Correctly parse `cdf-is-auto-retryable` header when false ([#2817](https://github.com/cognitedata/cognite-sdk-python/issues/2817)) ([6077788](https://github.com/cognitedata/cognite-sdk-python/commit/607778845caad89742d5dbb063163c7263d5c7fc))

## [8.15.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.14.0...v8.15.0) (2026-08-31)


### Features

* **CDM:** CogniteStateSet to cdm/v1.py + StateSetEntry helper class (DM-4075) ([#2785](https://github.com/cognitedata/cognite-sdk-python/issues/2785)) ([cf33cff](https://github.com/cognitedata/cognite-sdk-python/commit/cf33cffe47712a3919f1785ad8bd80297b437e0c))
* **state time series:** Add insert method for states datapoints (DM-4078) ([#2797](https://github.com/cognitedata/cognite-sdk-python/issues/2797)) ([76ca320](https://github.com/cognitedata/cognite-sdk-python/commit/76ca320e87712d97a897028999ec3e7e895e38cd))


### Bug Fixes

* **transformations:** external data sources endpoint is create-only, not upsert ([#2799](https://github.com/cognitedata/cognite-sdk-python/issues/2799)) ([b9eb747](https://github.com/cognitedata/cognite-sdk-python/commit/b9eb747f2455529b39782bc1d134d110785362ea))

## [8.14.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.13.0...v8.14.0) (2026-08-24)


### Features

* **config:** Add `ssl_config` to `global_config` (DM-3969) ([#2720](https://github.com/cognitedata/cognite-sdk-python/issues/2720)) ([3a76a19](https://github.com/cognitedata/cognite-sdk-python/commit/3a76a19acd52ebb75d897f77d07779b2022eaa86))
* **data modeling:** merge records sync and sync_resume into a chunk-yielding generator ([#2755](https://github.com/cognitedata/cognite-sdk-python/issues/2755)) ([0fbe857](https://github.com/cognitedata/cognite-sdk-python/commit/0fbe85710fc5cb0955cb5d8708095af7c5b41db5))


### Bug Fixes

* **datapoints:** cancel and await outstanding tasks also on failure ([#2775](https://github.com/cognitedata/cognite-sdk-python/issues/2775)) ([36ed7de](https://github.com/cognitedata/cognite-sdk-python/commit/36ed7de04c86f0675b9ad36fe8813333dd85824a))
* **datapoints:** passing emtpy list of time series ids to retrieve latest datapoints no longer fails when converted to pandas ([#2769](https://github.com/cognitedata/cognite-sdk-python/issues/2769)) ([c70d872](https://github.com/cognitedata/cognite-sdk-python/commit/c70d872abf2423222c0a0f46c2e6620430c13925))
* **mocks:** add config to Cognite client mock ([#2770](https://github.com/cognitedata/cognite-sdk-python/issues/2770)) ([6e3837d](https://github.com/cognitedata/cognite-sdk-python/commit/6e3837d1e2cc169793551620493ebddcf0d6e7bb))
* **pandas:** Support pandas v3 timestamp semantics while preserving v2 behavior (DM-3534) ([#2780](https://github.com/cognitedata/cognite-sdk-python/issues/2780)) ([6da7399](https://github.com/cognitedata/cognite-sdk-python/commit/6da73997d8b71cdf20ac632d453104fd9baacf82))
* **records:** reject a filter limit above 1000 instead of truncating ([#2751](https://github.com/cognitedata/cognite-sdk-python/issues/2751)) ([c758433](https://github.com/cognitedata/cognite-sdk-python/commit/c758433e86ec8117810bcf1875945887a38b5d5f))
* **SyntaxWarning:** Fix unnecessary SyntaxWarning in SyncApi (docstring not marked as r(aw)) ([#2771](https://github.com/cognitedata/cognite-sdk-python/issues/2771)) ([e97333d](https://github.com/cognitedata/cognite-sdk-python/commit/e97333d651a97fd2a096216c375d524a56c18807))

## [8.13.0](https://github.com/cognitedata/cognite-sdk-python/compare/v8.12.0...v8.13.0) (2026-08-13)


### Features

* **credentials:** let users choose the account for interactive login (DM-3512) ([#2730](https://github.com/cognitedata/cognite-sdk-python/issues/2730)) ([bef4f27](https://github.com/cognitedata/cognite-sdk-python/commit/bef4f27a836b2e93410fd2411e59043ee28a5cc0))
* **functions:** add py314 to RunTime ([#2735](https://github.com/cognitedata/cognite-sdk-python/issues/2735)) ([cf66c51](https://github.com/cognitedata/cognite-sdk-python/commit/cf66c51a8b73c243a7d1a8f742fb137463386f67))
* **streams:** rename StreamTemplateWriteSettings to StreamWriteSettings ([#2753](https://github.com/cognitedata/cognite-sdk-python/issues/2753)) ([801ee75](https://github.com/cognitedata/cognite-sdk-python/commit/801ee75c61c49024f79701ea10dacf46706b03fc))
* **transformations:** add external data sources client API ([#2732](https://github.com/cognitedata/cognite-sdk-python/issues/2732)) ([60b6c36](https://github.com/cognitedata/cognite-sdk-python/commit/60b6c36e42c60020198f298ad784580e00c0bdc2))


### Bug Fixes

* **records:** validate property paths instead of splitting bare strings ([#2747](https://github.com/cognitedata/cognite-sdk-python/issues/2747)) ([b90a384](https://github.com/cognitedata/cognite-sdk-python/commit/b90a3847d0ee49e5eaa37b8ae980cf1b6fe4d0eb))

## [8.12.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.11.0...cognite-sdk-python-v8.12.0) (2026-08-05)


### Features

* **ACLs:** Add missing acl: slaAcl ([#2741](https://github.com/cognitedata/cognite-sdk-python/issues/2741)) ([3025817](https://github.com/cognitedata/cognite-sdk-python/commit/302581728940c28fc21be40f8180d41effd9d5b8))
* **agents:** add subagents support to agents ([#2737](https://github.com/cognitedata/cognite-sdk-python/issues/2737)) ([0cb4a50](https://github.com/cognitedata/cognite-sdk-python/commit/0cb4a501c94925a7d5ad9f35668ed7afa502db7f))
* **records:** accept unprefixed MovingFunctions values ([#2743](https://github.com/cognitedata/cognite-sdk-python/issues/2743)) ([58ed952](https://github.com/cognitedata/cognite-sdk-python/commit/58ed952be73af8620071ac5b053daf7580756c95))
* **records:** aggregate endpoint ([#2705](https://github.com/cognitedata/cognite-sdk-python/issues/2705)) ([72af69b](https://github.com/cognitedata/cognite-sdk-python/commit/72af69b36bf30feafabea401cb9ade1ae3d7fdf8))

## [8.11.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.10.0...cognite-sdk-python-v8.11.0) (2026-07-31)


### Features

* **ACLs:** Add missing acls: simulatorsAcl, cogUnitsAcl, appHostingAcl, chartsAdminAcl ([#2693](https://github.com/cognitedata/cognite-sdk-python/issues/2693)) ([a290589](https://github.com/cognitedata/cognite-sdk-python/commit/a290589c2aa99fbd3250e7f0003a67e4988d432b))
* **agents:** support expanded reasoning response in agent chat ([#2634](https://github.com/cognitedata/cognite-sdk-python/issues/2634)) ([d364faa](https://github.com/cognitedata/cognite-sdk-python/commit/d364faaecf8f4033a90a2af13f460663e5d8c24a))
* **alpha:** record view CRUD support ([#2722](https://github.com/cognitedata/cognite-sdk-python/issues/2722)) ([b60a3a8](https://github.com/cognitedata/cognite-sdk-python/commit/b60a3a8a073c80e522f1c47622e9b84d1ef818f5))
* **records:** filter endpoint ([#2699](https://github.com/cognitedata/cognite-sdk-python/issues/2699)) ([cfc7a20](https://github.com/cognitedata/cognite-sdk-python/commit/cfc7a20de3598832ff4dd60af11fbd7916d7a142))
* **records:** sync endpoint ([#2698](https://github.com/cognitedata/cognite-sdk-python/issues/2698)) ([200c1a7](https://github.com/cognitedata/cognite-sdk-python/commit/200c1a7c01b92701259c0ff225c5019571bf2ff5))
* **SimInt:** Add `delete_oldest` option to model revision creation ([#2725](https://github.com/cognitedata/cognite-sdk-python/issues/2725)) ([6af5345](https://github.com/cognitedata/cognite-sdk-python/commit/6af53454d1864085e91988add479ad401f68aabc))
* Support include_llm_prompt flag in DebugParameters ([#2707](https://github.com/cognitedata/cognite-sdk-python/issues/2707)) ([8d966f6](https://github.com/cognitedata/cognite-sdk-python/commit/8d966f660bada1172f7003a3e43331b1cf316746))
* support multimodal input in agent chat ([#2717](https://github.com/cognitedata/cognite-sdk-python/issues/2717)) ([502abda](https://github.com/cognitedata/cognite-sdk-python/commit/502abdafa104b8109c57b744a0fa799ecf5a3b68))
* **transformations:** add external data source data classes ([#2729](https://github.com/cognitedata/cognite-sdk-python/issues/2729)) ([4f449dd](https://github.com/cognitedata/cognite-sdk-python/commit/4f449dd71203caa1ae2938bf839ae115737222cc))


### Bug Fixes

* **data workflow tests:** cancel running workflow executions before delete ([#2703](https://github.com/cognitedata/cognite-sdk-python/issues/2703)) ([dc9ead1](https://github.com/cognitedata/cognite-sdk-python/commit/dc9ead1c22c61f4f97d9621f2cfa7b026fa57d01))
* Retrieving routine revision with zero valued input or empty time series external ID in the configuration ([#2470](https://github.com/cognitedata/cognite-sdk-python/issues/2470)) ([5a2ac55](https://github.com/cognitedata/cognite-sdk-python/commit/5a2ac556ce501e530c5de194adc25d3c830d769c))
* support Pyodide 314 IN_PYODIDE rename for browser detection ([#2711](https://github.com/cognitedata/cognite-sdk-python/issues/2711)) ([7d5e3df](https://github.com/cognitedata/cognite-sdk-python/commit/7d5e3df1a74e429f772c982c8700cf8ffd440291))
* **tests:** use real function id in workflow version list fixture ([#2733](https://github.com/cognitedata/cognite-sdk-python/issues/2733)) ([74fc9df](https://github.com/cognitedata/cognite-sdk-python/commit/74fc9dfb19be2f8c4dc8f3562c32dfb3cc626b0d))


### Documentation

* **Files:** Add tip section to FilesAPI methods regarding "Data Modeling Files API" ([#2692](https://github.com/cognitedata/cognite-sdk-python/issues/2692)) ([8b99b98](https://github.com/cognitedata/cognite-sdk-python/commit/8b99b98b0c1db805b90029ea7221a44cd90ffce0))

## [8.10.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.9.0...cognite-sdk-python-v8.10.0) (2026-06-22)


### Features

* **Data Modeling, Time Series:** Extend Data Modeling with Time Series /retrieve + /list (DM-3842) ([#2672](https://github.com/cognitedata/cognite-sdk-python/issues/2672)) ([d8e8d83](https://github.com/cognitedata/cognite-sdk-python/commit/d8e8d830bf52ae6c11d128ad819715c87633bebe))
* **metering:** add Python SDK support for the Metering API ([#2663](https://github.com/cognitedata/cognite-sdk-python/issues/2663)) ([9077f00](https://github.com/cognitedata/cognite-sdk-python/commit/9077f007a1801a7eb36d312f7b50bcc276ccc704))
* **records:** add upsert endpoint ([#2679](https://github.com/cognitedata/cognite-sdk-python/issues/2679)) ([f862306](https://github.com/cognitedata/cognite-sdk-python/commit/f862306fe62a55230a7593345955c2ba4eb94386))
* **workflows:** add WorkflowRecordStreamTriggerRule to workflow triggers ([#2690](https://github.com/cognitedata/cognite-sdk-python/issues/2690)) ([9ecf95c](https://github.com/cognitedata/cognite-sdk-python/commit/9ecf95c7ab2c8e9a6739f2295a8a61d2f165d92f))


### Bug Fixes

* **docs:** correct typo in Postgres Gateway Users retrieve URL ([#2685](https://github.com/cognitedata/cognite-sdk-python/issues/2685)) ([89dafd1](https://github.com/cognitedata/cognite-sdk-python/commit/89dafd116a34d00aea05d10d7c7e2d41fe09acba))
* don't inject null cursor in _list_generator_raw_responses ([#2684](https://github.com/cognitedata/cognite-sdk-python/issues/2684)) ([7934665](https://github.com/cognitedata/cognite-sdk-python/commit/793466576823bc307d209b10f91967bc19ecb902))
* **exceptions:** Raise specific error CogniteNotFoundError also on 404 ([#2689](https://github.com/cognitedata/cognite-sdk-python/issues/2689)) ([4831bca](https://github.com/cognitedata/cognite-sdk-python/commit/4831bcad1470d270ab03c37692648be06314ee4a))
* narrow Sequence to Iterable in transformer mixins ([#2691](https://github.com/cognitedata/cognite-sdk-python/issues/2691)) ([aa2316c](https://github.com/cognitedata/cognite-sdk-python/commit/aa2316c8578ff5fa97ca143194a42c36548c6354))

## [8.9.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.8.0...cognite-sdk-python-v8.9.0) (2026-06-08)


### Features

* **records:** ingest endpoint ([#2652](https://github.com/cognitedata/cognite-sdk-python/issues/2652)) ([186140b](https://github.com/cognitedata/cognite-sdk-python/commit/186140bcc80964b7c31277d2b18f4fe41024a76d))

## [8.8.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.7.0...cognite-sdk-python-v8.8.0) (2026-06-08)


### Features

* **config:** Add global config validation ([#2664](https://github.com/cognitedata/cognite-sdk-python/issues/2664)) ([5be58e2](https://github.com/cognitedata/cognite-sdk-python/commit/5be58e2371cc264af2b7fb7ee8bd4859e345fcb4))
* **Data Modeling, Files:** Add files api to data modeling with /retrieve and /list ([#2647](https://github.com/cognitedata/cognite-sdk-python/issues/2647)) ([fcd74e6](https://github.com/cognitedata/cognite-sdk-python/commit/fcd74e698606b1aa7c60f305acfeff12ca7bc24a))
* **Data Modeling, Files:** Extend DM Files with all download methods (DM-3842) ([#2653](https://github.com/cognitedata/cognite-sdk-python/issues/2653)) ([59d9756](https://github.com/cognitedata/cognite-sdk-python/commit/59d97569c2e6e7dd33cdd804e32680421cb926e9))
* **Data Modeling, Files:** Extend DM Files with all upload methods (DM-3842) ([#2665](https://github.com/cognitedata/cognite-sdk-python/issues/2665)) ([f7e74ab](https://github.com/cognitedata/cognite-sdk-python/commit/f7e74ab867d2a7e17754b75961378266d7e66ed4))
* **records:** add delete endpoint with infrastructure scaffolding ([#2631](https://github.com/cognitedata/cognite-sdk-python/issues/2631)) ([630a343](https://github.com/cognitedata/cognite-sdk-python/commit/630a34322477225e3d3f084ad7a005e77ec7530e))
* Update hosted extractor API maturity ([#2668](https://github.com/cognitedata/cognite-sdk-python/issues/2668)) ([a233d8a](https://github.com/cognitedata/cognite-sdk-python/commit/a233d8a640616baff535b3dd0606fd717f9f50b8))


### Bug Fixes

* **credentials:** token cache reuse issue for OAuthDeviceCode (DM-3772) ([#2605](https://github.com/cognitedata/cognite-sdk-python/issues/2605)) ([7c76170](https://github.com/cognitedata/cognite-sdk-python/commit/7c76170e4bd43db7c9b4151bae2acd1b4bc520da))
* **files:** raise CogniteFileUploadError instead of leaking CogniteHTTPStatusError on blob PUT failures ([#2646](https://github.com/cognitedata/cognite-sdk-python/issues/2646)) ([6904cd7](https://github.com/cognitedata/cognite-sdk-python/commit/6904cd7ac1f715017054460d30c78dc7f86a4ae7))


### Documentation

* greatly improve sidebar sectioning and expand Data Modeling (DM-3846) ([#2667](https://github.com/cognitedata/cognite-sdk-python/issues/2667)) ([9ffab8c](https://github.com/cognitedata/cognite-sdk-python/commit/9ffab8c60113704a74a270fef4abcb3d85c5b53c))

## [8.7.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.6.0...cognite-sdk-python-v8.7.0) (2026-05-27)


### Features

* **Data Modeling:** support usedFor=record on containers ([#2621](https://github.com/cognitedata/cognite-sdk-python/issues/2621)) ([8a8a106](https://github.com/cognitedata/cognite-sdk-python/commit/8a8a106b47f775a78652eee5513edf8398d66f04))


### Bug Fixes

* **Files:** Fix pyodide fstat not returning actual file size but 0 ([#2649](https://github.com/cognitedata/cognite-sdk-python/issues/2649)) ([b191b2b](https://github.com/cognitedata/cognite-sdk-python/commit/b191b2b0c615a37c65f1615b115c11ffd3bbccf2))
* **Functions:** skip pip validation on browser use ([#2638](https://github.com/cognitedata/cognite-sdk-python/issues/2638)) ([c3fbdfa](https://github.com/cognitedata/cognite-sdk-python/commit/c3fbdfaea7ca66d80bc1357b3982b9d35d233427))


### Documentation

* **Functions:** clarify type annotation restrictions when using function_handle ([#2639](https://github.com/cognitedata/cognite-sdk-python/issues/2639)) ([98154b0](https://github.com/cognitedata/cognite-sdk-python/commit/98154b01973f853994169d29fad73a52cc6cbd85))

## [8.6.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.5.0...cognite-sdk-python-v8.6.0) (2026-05-20)


### Features

* Add ability to use datetime objects or time-shift strings in TimestampRange ([#2432](https://github.com/cognitedata/cognite-sdk-python/issues/2432)) ([85debd3](https://github.com/cognitedata/cognite-sdk-python/commit/85debd305d568aed34392a52b61d155bbd3356fa))


### Bug Fixes

* respect HTTP(S)_PROXY env vars for httpx client ([#2632](https://github.com/cognitedata/cognite-sdk-python/issues/2632)) ([ac60c0e](https://github.com/cognitedata/cognite-sdk-python/commit/ac60c0e79c00ec3afe2f3f059e4246661bf73705))

## [8.5.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.4.0...cognite-sdk-python-v8.5.0) (2026-05-18)


### Features

* **Workflows:** Add missing unknown classes for future-compatibility ([#2623](https://github.com/cognitedata/cognite-sdk-python/issues/2623)) ([5c74927](https://github.com/cognitedata/cognite-sdk-python/commit/5c74927b808f77e295bffe76c5c1d5f97e281867))


### Bug Fixes

* **capabilities:** add missing RUN action to FunctionsAcl ([#2614](https://github.com/cognitedata/cognite-sdk-python/issues/2614)) ([fd97419](https://github.com/cognitedata/cognite-sdk-python/commit/fd97419a87aade63e796d8bd106a20284aba99ee))
* deprecate public api_client property. warn on async api_client footgun on sync client ([#2618](https://github.com/cognitedata/cognite-sdk-python/issues/2618)) ([4b38aa0](https://github.com/cognitedata/cognite-sdk-python/commit/4b38aa05007ce7b1bdab9e1038ab032030655f3d))
* **iam:** tolerate partial Session response when caller lacks sessionsAcl:LIST ([#2617](https://github.com/cognitedata/cognite-sdk-python/issues/2617)) ([754fbc6](https://github.com/cognitedata/cognite-sdk-python/commit/754fbc676766bd3fc31bd87edea6cd5bb873f2e4))


### Documentation

* **simulators:** improve type hints and default values for some arguments in the simulator module ([#2624](https://github.com/cognitedata/cognite-sdk-python/issues/2624)) ([b16a310](https://github.com/cognitedata/cognite-sdk-python/commit/b16a31063a68bf072ed6e797d82461036e25519e))

## [8.4.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.3.0...cognite-sdk-python-v8.4.0) (2026-05-07)


### Features

* **Data Modeling (alpha):** add `instances.sync_with_file_cache` for /sync jobs with file cache (DM-3759) ([#2599](https://github.com/cognitedata/cognite-sdk-python/issues/2599)) ([df273dc](https://github.com/cognitedata/cognite-sdk-python/commit/df273dc2a1315b289794b49626f723c3f6eb5551))

## [8.3.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.2.0...cognite-sdk-python-v8.3.0) (2026-05-05)


### Features

* **Data Modeling:** change data modeling /sync default mode to two_phase ([#2595](https://github.com/cognitedata/cognite-sdk-python/issues/2595)) ([642b9bb](https://github.com/cognitedata/cognite-sdk-python/commit/642b9bbb88e56a1ab9df1e0cdc418592ab0ed013))
* **files:** Support automatic upload of files larger than 5GB ([#2566](https://github.com/cognitedata/cognite-sdk-python/issues/2566)) ([dd4bbb7](https://github.com/cognitedata/cognite-sdk-python/commit/dd4bbb780c6d5067ac73f934791e9cf071ea6117))


### Bug Fixes

* **Data Modeling:** Add missing imports + add code examples ([#2601](https://github.com/cognitedata/cognite-sdk-python/issues/2601)) ([d13b22a](https://github.com/cognitedata/cognite-sdk-python/commit/d13b22a718862723648938d5ad8a763ec765bd3f))
* **Datapoints:** restore plain identifier column names in returned dataframes ([#2603](https://github.com/cognitedata/cognite-sdk-python/issues/2603)) ([9e1e910](https://github.com/cognitedata/cognite-sdk-python/commit/9e1e9103fdf7d0c3eb582714a76c6659c32d4135))
* Transformation notification response class ([#2600](https://github.com/cognitedata/cognite-sdk-python/issues/2600)) ([2633e59](https://github.com/cognitedata/cognite-sdk-python/commit/2633e598c9ab46110e8cdfcf82d4615946ea5c3c))

## [8.2.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.1.0...cognite-sdk-python-v8.2.0) (2026-04-27)


### Features

* **functions:** Add py313 to RunTime for Cognite Functions ([#2582](https://github.com/cognitedata/cognite-sdk-python/issues/2582)) ([43efd75](https://github.com/cognitedata/cognite-sdk-python/commit/43efd75ccbce57d616207199f85c4d2205644eeb))


### Bug Fixes

* **datapoints:** restore backpressure in insert_multiple to fix memory regression vs v7 ([#2594](https://github.com/cognitedata/cognite-sdk-python/issues/2594)) ([73b28fc](https://github.com/cognitedata/cognite-sdk-python/commit/73b28fcc0bb571f87caa23c34789bd435c23689d))

## [8.1.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.0.7...cognite-sdk-python-v8.1.0) (2026-04-23)


### Features

* **agents:** add QueryAgentTool (in preview) for the new data modeling query tool type ([#2569](https://github.com/cognitedata/cognite-sdk-python/issues/2569)) ([31549a4](https://github.com/cognitedata/cognite-sdk-python/commit/31549a426769555ac90e38c05a51665875e9eda3))


### Bug Fixes

* **agents:** expose runtime version on agent models ([#2568](https://github.com/cognitedata/cognite-sdk-python/issues/2568)) ([2219c53](https://github.com/cognitedata/cognite-sdk-python/commit/2219c53e7d2a288eeb2c32d6c54e09326c790ccb))
* **raw:** limit=-1 silently returned only the first chunk of rows ([#2588](https://github.com/cognitedata/cognite-sdk-python/issues/2588)) ([72bf48f](https://github.com/cognitedata/cognite-sdk-python/commit/72bf48fccf8f4c76aa2911a571eafda022e5deb3))


### Documentation

* Show correct accessors in the documentation ([#2563](https://github.com/cognitedata/cognite-sdk-python/issues/2563)) ([46babc5](https://github.com/cognitedata/cognite-sdk-python/commit/46babc58ff0175652a2c196e54262ef4f87b6acc))

## [8.0.7](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v8.0.6...cognite-sdk-python-v8.0.7) (2026-04-10)


### Bug Fixes

* runtime issue in notebooks when using python 3.14 (DM-3678) ([#2560](https://github.com/cognitedata/cognite-sdk-python/issues/2560)) ([5573478](https://github.com/cognitedata/cognite-sdk-python/commit/55734782f18348a2e8e1fcd9a16366d105ac7fba))

## [8.0.6] - 2026-04-08
### Fixed
- Filters are hashable again (regression introduced in 8.0.0). Be aware that they compare and hash based on identity (as before).

## [8.0.5] - 2026-03-30
### Fixed
- Handle invalid geo locations better on Assets and Files.

## [8.0.4] - 2026-03-29
### Added
- Public `load_if` method on data classes to conditionally load data from dictionaries.
- Improved `load` methods for `DataModelingId`, `VersionedDataModelingId` and `InstanceId`.

## [8.0.3] - 2026-03-28
### Added
- Client conversion methods to switch between sync and async clients: `AsyncCogniteClient.as_sync()` and `CogniteClient.as_async()`.

### Fixed
- Task ordering bug in `execute_async_tasks_with_fail_fast` when all tasks succeed (e.g., retrieve).

## [8.0.2] - 2026-03-27
### Fixed
- Compatibility with older Pyodide versions through targeted patching.

## [8.0.1] - 2026-03-26
### Fixed
- Issue when using Streamlit (running with Pyodide).

## [8.0.0] - 2026-03-25
### Dependency
- **httpx**: The SDK now uses `httpx` instead of `requests` for HTTP operations. This is a new required dependency that enables the new async interface.

### Added
- **Async Support**: The SDK now provides full async support. The main client is now `AsyncCogniteClient`, but the synchronous `CogniteClient` is still available for backward compatibility. An important implementation detail is that it just wraps `AsyncCogniteClient`.
- All helper/utility methods on data classes now have an async variant. A few examples: Class `Asset` has `children` and now also `children_async`, `subtree` and `subtree_async`, class `Function` now has `call` and `call_async`, class `TimeSeries` now has `latest` and `latest_async` etc.
- Instantiating a client has gotten a tiny bit simpler, by allowing either `cluster` or `base_url` to be passed. When passing cluster, it is expected to be on the form 'https://{cluster}.cognitedata.com'
- The context manager `FileMultipartUploadSession`, returned by a call to one of the Files API methods `multipart_upload_content` or `multipart_upload_content_session`, now also supports async; you can enter with `async with`, and upload parts using `await upload_part_async`.
- The SDK now ships with a new mock for the async client, namely `AsyncCogniteClientMock`. Both it and the previous `CogniteClientMock` are greatly improved and provide better type safety, checking of call signatures and spec_set=True is now enforced for all APIs (even the mocked client itself), through the use of `create_autospec` and bottom-up construction of nested APIs.
- With the move to an async client, concurrency now works in Pyodide e.g. Jupyter-Lite in the browser. This also means that user interfaces like Streamlit won't freeze while resources from CDF are being fetched!
- File upload speeds are now significantly faster on Windows after `requests` is gone!
- Datapoints API method `retrieve_dataframe` and all `to_pandas` methods on datapoints-container-like objects now accept a new parameter: `include_unit` (`bool`). Time series using physical units via `unit_external_id`, will end up as part of the pandas DataFrame columns (like aggregate info).

### Removed
- The generic `aggregate` method on classic CDF APIs has been removed (Assets, Events, Sequences and Time Series). Use one of the more specific `aggregate_count`, `aggregate_unique_values`, `aggregate_cardinality_values`, `aggregate_cardinality_properties`, or `aggregate_unique_properties` instead.
- The generic `aggregate` method on the Data Sets API and Files API has been replaced with `aggregate_count`.
- The aggregation data class `CountAggregate` has been removed. Methods now return the count (`int`) directly.
- The generic `filter` method on classic CDF APIs has been removed (Assets, Events, Sequences and Time Series). Use the normal `list` method instead and pass filters as `advanced_filters=...` instead.
- The method `trigger` on the Workflow Executions API has been removed. Use `run` instead.
- The method `create` on the Workflow Triggers API has been removed. Use `upsert` instead.
- The method `get_triggers` on the Workflow Triggers API has been removed. Use `list` instead.
- The method `get_trigger_run_history` on the Workflow Triggers API has been removed. Use `list_runs` instead.
- Data class `WorkflowTriggerCreate` has been removed. Use `WorkflowTriggerUpsert`.
- The method `as_primitive` method on the identifier data class `WorkflowVersionId` has been removed. Use `as_tuple` instead.
- The methods `insert`, `retrieve`, `retrieve_last_row` and `retrieve_dataframe` on the Sequence Data API no longer support the parameter `column_external_ids`. Use `columns` instead.
- The `__iter__` method has been removed from all APIs. Use `__call__` instead: `for ts in client.time_series()`. This makes it seamless to pass one or more parameters.
- The helper methods on `client.iam`, `compare_capabilities` and `verify_capabilities` no longer support the `ignore_allscope_meaning` parameter.
- The Templates API has been completely removed from the SDK (the API service has already been shut off).
- The separate beta `CogniteClient` has been removed. Note: APIs currently in alpha/beta are (already) implemented directly on the main client and throw warnings on use.
- **Data Modeling**: System-managed, read-only properties for `CogniteFile` in `../cdm/v1.py`, `is_uploaded` and `uploaded_time`, have been removed from the `CogniteFileApply` class.
- **Data Modeling**: The write class for classic time series, `TimeSeriesWrite` no longer has the field `instance_id`. All time series with instance ID must be created through the Data Modeling API, so this was confusing.
- **Data Modeling**: The write class for classic file, `FileMetadataWrite` no longer has the field `instance_id`. All files with instance ID must be created through the Data Modeling API, so this was confusing.
- **Data Modeling**: The method `load_yaml` on the data class `Query` has been removed. Use `load` instead.
- **Datapoints**: Datapoints API method `retrieve_dataframe_in_tz` has been removed. Use `retrieve`, `retrieve_arrays` or `retrieve_dataframe` and specify `timezone` instead.
- **Datapoints**: All references to `legacy_name` on time series data classes and API have been removed.
- **Datapoints**: Data class `DataPointSubscriptionCreate` has been removed. Use `DataPointSubscriptionWrite`.
- **Datapoints**: The `error` attribute has been removed from the `Datapoints` class (moved to `SyntheticDatapoints`).
- **Datapoints**: Removed `include_errors` parameter from `Datapoints.to_pandas()`. This parameter only applies to `SyntheticDatapoints.to_pandas()`.
- **Datapoints**: Iterating through a `DatapointsArray` is no longer supported. Access the numpy arrays directly and use vectorised operations instead.
- **Datapoints**: Extending a `Datapoints` instance is no longer supported.
- **Datapoints**: Passing `column_names` to the Datapoints API method `retrieve_dataframe` or to `to_pandas` on any datapoints-container-like instance is no longer supported. The resolving is now dynamic with the precedence order: instance ID, then external ID and lastly (internal) ID.
- **Datapoints**: When using the Datapoints API to request datapoints, passing dictionaries with individual settings is no longer supported. Pass raw identifiers (`str`, `int`, `NodeId`) or `DatapointsQuery`.

### Changed
- Attributes on all "read" data classes now have the correct type (typically no longer `Optional[...]`), meaning type inference will be correct. If you try to instantiate these classes directly (*you shouldn't* - use the write versions instead!), you will see that all required parameters in the API response will also be required on the object.
- All (HTTP) responses from the SDK (returned by e.g. `client.post` or `client.get`) are now of type `CogniteHTTPResponse` (from `cognite.client.response`) instead of the specific type from the underlying http library to support future http-client changes.
- Parameter `partitions` has been removed from all `__call__` methods except for the Raw Rows API (which has special handling for it). It was previously being ignored with the added side effect of ignoring `chunk_size` stemming from a very early API design oversight.
- The method `retrieve` on the Workflow Versions API no longer accepts `workflow_external_id` and `version` as separate arguments. Pass a single or a sequence of `WorkflowVersionId` (tuples also accepted).
- When loading a `ViewProperty` or `ViewPropertyApply`, the resource dictionary must contain the `"connectionType"` key or an error is raised.
- The specific exceptions `CogniteDuplicatedError` and `CogniteNotFoundError` should now always be used when appropriate (previously certain API endpoints always used `CogniteAPIError`).
- `ModelFailedException` has changed name to `CogniteModelFailedError`.
- For `class Transformation`, which used to have an async `run` method, this is now named `run_async` to unify the overall interface. The same applies to the `cancel` and `jobs` methods for the same class, and `update` and `wait` on `TransformationJob`.
- **ClientConfig**: `max_workers` has functionally been removed (just throws a warning). Concurrency is now controlled via `global_config.concurrency_settings`. See the [Settings documentation](https://cognite-sdk-python.readthedocs-hosted.com/en/stable/settings.html#concurrency-settings) for details.
- **ClientConfig**: `timeout` default has been increased from 30 sec to 60 sec.
- **global_config**: New setting `follow_redirects` that controls whether or not to follow redirects. Defaults to `False`.
- **global_config**: New setting `file_download_chunk_size` that allows you to override the chunk size for streaming file downloads. Defaults to `None` (auto).
- **global_config**: New setting `file_upload_chunk_size` that allows you to override the chunk size for streaming file uploads.
- **global_config**: `proxies` have been replaced by `proxy` and follow httpx directly. See: [Proxies - HTTPX](https://www.python-httpx.org/advanced/proxies/)
- **global_config**: `max_retry_backoff` default has been increased from 30 sec to 60 sec.
- **global_config**: `max_connection_pool_size` default has been reduced from 50 to 20.
- **Data Modeling**: The default value for the `operator` parameter in the `InstancesAPI.search` method has been changed to `AND` (which previously defaulted to 'OR' behavior). This change provides more precise search results by default, requiring all search terms to be present. If you need the previous behavior of matching any search term, explicitly pass `operator='OR'`.
- **Data Modeling**: All typed instance apply classes, e.g. `CogniteAssetApply` from `cognite.client.data_classes.data_modeling.cdm.v1` (or `extractor_extensions.v1`) now work with patch updates (using `replace=False`). Previously, all unset fields would be dumped as `None` and thus cleared/nulled in the backend database. Now, any unset fields are not dumped and will not clear an existing value (unless used with `replace=True`).
- **Data Modeling**: For users of the Data Modeling API method `sync`, the data classes have been split from those used in `query`. They can be recognized by simply appending `Sync` to the end, e.g. `Query` and `QuerySync`. Examples: `QuerySync`, `SelectSync`, `NodeResultSetExpressionSync` and `EdgeResultSetExpressionSync`.
- **Data Modeling**: When using `to_pandas` on a list of Data Modeling instances, the properties will be expanded by default (to separate columns). To get the old behaviour, pass `expand_properties=False`.
- **Data Modeling**: When using `to_pandas` on a list of Data Modeling instances, parameters `expand_metadata` and `metadata_prefix` are no longer silently ignored and will raise as unrecognized.
- **Data Modeling**: When using `get` on a list of Data Modeling instances, the parameter `id` has been removed. Use `instance_id` (or `external_id` when there is no ambiguity on space).
- **Datapoints**: When using the Datapoints API to ingest datapoints through `insert_dataframe`, the parameters `external_id_headers` and `instance_id_headers` have been removed. The new logic infers the kind of identifier from the type of the column: an integer is an ID, a string is an external ID and a NodeId (or 2-tuple of space and ext.id) is an instance ID.
- **Datapoints**: The `.columns` of the returned pandas DataFrame from both Datapoints API method `retrieve_dataframe` and all `to_pandas` methods on datapoints-container-like objects are now pandas `MultiIndex`, where each level corresponds to the: time series identifiers (always present), then the possible aggregate-, granularity-, status code- and unit information. Any level with no information is automatically dropped.
- **Datapoints**: When using the Datapoints API to ingest datapoints, empty containers no longer raise `ValueError`, but short-circuit.
- **Datapoints**: The `Datapoints` class was previously (mis)used for several different API endpoints with different response structures. Dedicated classes have been introduced:
  - **retrieve_latest**: Now returns `LatestDatapoint` or `LatestDatapointList` instead of `Datapoints` or `DatapointsList`. `LatestDatapoint` has scalar values: `timestamp` is `datetime` (not `list[int]`), `value` is `float | str` (not a list). Use `has_datapoint` property to check if a datapoint was returned (or just `if dp: ...`).
  - **TimeSeries.latest()**: Now returns `LatestDatapoint` instead of `Datapoint | None`.
  - **Synthetic datapoints queries**: Now return `SyntheticDatapoints` or `SyntheticDatapointsList` instead of `Datapoints` or `DatapointsList`. The `error` field only exists on `SyntheticDatapoints` (where it belongs). Use `to_pandas(include_errors=True)` on `SyntheticDatapoints` to include the error column.
  - **Datapoint subscriptions**: `DatapointsUpdate.upserts` is now `SubscriptionDatapoints` instead of `Datapoints`.
- **Datapoints**: `Datapoints` and `DatapointsArray` now require `id` and `is_step`, `is_string` and `type`.

### Deprecated
- Accessing the Sequence Data API through the Sequence API should use `.data` instead of `.rows`. This may raise in a future version.

### Features

* Add deprecation warning for Vision API ([#2469](https://github.com/cognitedata/cognite-sdk-python/issues/2469)) ([ea1b662](https://github.com/cognitedata/cognite-sdk-python/commit/ea1b662b1d252381dfc99d8737539e9119f91f11))
* **signals:** Add support for subscribeSignals ACL ([#2500](https://github.com/cognitedata/cognite-sdk-python/issues/2500)) ([3b7d0e8](https://github.com/cognitedata/cognite-sdk-python/commit/3b7d0e84d514811fd82bdc061bd719b788152c0cb))


### Bug Fixes

* add last_called to TIME_ATTRIBUTES for datetime rendering ([#2487](https://github.com/cognitedata/cognite-sdk-python/issues/2487)) ([8afd420](https://github.com/cognitedata/cognite-sdk-python/commit/8afd420272a71b14e0f70442fdb18b9addc78e0a))
* avoid flaky workflow execution list test by comparing IDs ([#2488](https://github.com/cognitedata/cognite-sdk-python/issues/2488)) ([8fb5f58](https://github.com/cognitedata/cognite-sdk-python/commit/8fb5f588c99662a734757ef9b8a82fd57c929897))
* handle invalid geo locations better ([#2529](https://github.com/cognitedata/cognite-sdk-python/issues/2529)) ([581086e](https://github.com/cognitedata/cognite-sdk-python/commit/581086ea44d6de6c1aaeef211fdbf70e973f318d))



### Documentation

* add tool confirmation flow example to agents chat() ([#2543](https://github.com/cognitedata/cognite-sdk-python/issues/2543)) ([b76c56b](https://github.com/cognitedata/cognite-sdk-python/commit/b76c56b62bfa34e3c49a35cfa0f07d0b8a6cf24c))
* Fix sqlite syncing example ([#2463](https://github.com/cognitedata/cognite-sdk-python/issues/2463)) ([08da799](https://github.com/cognitedata/cognite-sdk-python/commit/08da7993d39e64be26f79fba41bc3d8b04472680))
* reorder top-level doc sections, separate DM from legacy (DM-3572) ([#2481](https://github.com/cognitedata/cognite-sdk-python/issues/2481)) ([3db85d7](https://github.com/cognitedata/cognite-sdk-python/commit/3db85d76917137d12fb30bcf99efb16ae2de5575))


## [7.92.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v7.91.2...cognite-sdk-python-v7.92.0) (2026-02-18)


### Features

* **SyntheticTimeSeries:** add optional timezone argument to the query method ([#2465](https://github.com/cognitedata/cognite-sdk-python/issues/2465)) ([5093814](https://github.com/cognitedata/cognite-sdk-python/commit/5093814213686c91850ad534900fb9a2b889e49c))
* **workflows:** add maxConcurrentExecutions support ([#2479](https://github.com/cognitedata/cognite-sdk-python/issues/2479)) ([baecf3d](https://github.com/cognitedata/cognite-sdk-python/commit/baecf3dbeafb6e7bebcf418cf28061b9d511eb39))


### Documentation

* add data modelling debugging data classes to the docs ([#2476](https://github.com/cognitedata/cognite-sdk-python/issues/2476)) ([c523322](https://github.com/cognitedata/cognite-sdk-python/commit/c523322efc23594e36cd6819b8b19783b93dedf5))
* improve readability of API method signatures ([#2460](https://github.com/cognitedata/cognite-sdk-python/issues/2460)) ([f9cf998](https://github.com/cognitedata/cognite-sdk-python/commit/f9cf998d261a2da6cc1609feaa6ab6055ad137b0))

## [7.91.2](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v7.91.1...cognite-sdk-python-v7.91.2) (2026-01-23)


### Bug Fixes

* Fix how paths are concatenated in _get_base_url_with_base_path to handle urls with gateway ([#2448](https://github.com/cognitedata/cognite-sdk-python/issues/2448)) ([88c64f5](https://github.com/cognitedata/cognite-sdk-python/commit/88c64f5a69b7b7c232f82e3a10390561c295cb26))

## [7.91.1](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v7.91.0...cognite-sdk-python-v7.91.1) (2026-01-13)


### Bug Fixes

* handle missing id in TimeSeriesID for broken subscription references ([#2426](https://github.com/cognitedata/cognite-sdk-python/issues/2426)) ([7ce839c](https://github.com/cognitedata/cognite-sdk-python/commit/7ce839c0e2a917ec828b2e4538b0aab089404dcf))
* restore log flow to root logger on disable (DM-3439) ([#2429](https://github.com/cognitedata/cognite-sdk-python/issues/2429)) ([7c6f363](https://github.com/cognitedata/cognite-sdk-python/commit/7c6f36325cdff2e9eeb9573ca031511917dd531d))

## [7.91.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v7.90.1...cognite-sdk-python-v7.91.0) (2026-01-06)


### Features

* **simint:** make `simulator_integration_external_id` optional on runs, routines and routine revisions ([#2420](https://github.com/cognitedata/cognite-sdk-python/issues/2420)) ([a18702b](https://github.com/cognitedata/cognite-sdk-python/commit/a18702b10e940bec9684589c86bd375a23613258))
* **workflow-triggers:** add pause and resume functionality ([#2413](https://github.com/cognitedata/cognite-sdk-python/issues/2413)) ([1afc695](https://github.com/cognitedata/cognite-sdk-python/commit/1afc6951e26c9b1c59a63aca5a0b69fd19d6473e))


### Bug Fixes

* add warning when operator is not passed to instances/search ([#2390](https://github.com/cognitedata/cognite-sdk-python/issues/2390)) ([8f8af02](https://github.com/cognitedata/cognite-sdk-python/commit/8f8af0283f61015f40723e91a1a7bc13b58e861a))

## [7.90.1](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v7.90.0...cognite-sdk-python-v7.90.1) (2025-11-27)


### Bug Fixes

* Device code authentication fails. ([#2394](https://github.com/cognitedata/cognite-sdk-python/issues/2394)) ([24e6078](https://github.com/cognitedata/cognite-sdk-python/commit/24e607839c322babcf32c1cd48003fc9303d24ae))

## [7.90.0](https://github.com/cognitedata/cognite-sdk-python/compare/cognite-sdk-python-v7.89.0...cognite-sdk-python-v7.90.0) (2025-11-26)


### Features

* workflows: Allow status for workflow task updates ([#2392](https://github.com/cognitedata/cognite-sdk-python/issues/2392)) ([24673c5](https://github.com/cognitedata/cognite-sdk-python/commit/24673c58350ee6865bb606c0dd0055da96da90a5))


### Bug Fixes

* dont send null for system-managed props CogniteFile ([#2414](https://github.com/cognitedata/cognite-sdk-python/issues/2414)) ([35bb475](https://github.com/cognitedata/cognite-sdk-python/commit/35bb475ed91dfa36063799364f335e0a6e65e708))

## [7.89.0](https://github.com/cognitedata/cognite-sdk-python/compare/v7.88.0...v7.89.0) (2025-11-04)


### Features

* **simint-alpha:** add kind=long routines support ([#2388](https://github.com/cognitedata/cognite-sdk-python/issues/2388)) ([e9e2c9e](https://github.com/cognitedata/cognite-sdk-python/commit/e9e2c9ee7965aed71b1b8db4f609ab3cb17a7e22))

## [7.88.0](https://github.com/cognitedata/cognite-sdk-python/compare/v7.87.0...v7.88.0) (2025-10-22)


### Features

* add labels property to agents SDK ([#2372](https://github.com/cognitedata/cognite-sdk-python/issues/2372)) ([489c703](https://github.com/cognitedata/cognite-sdk-python/commit/489c703aa70530559546d36e8063cbe2d0c0149a))


### Documentation

* fix agent_id to agent_external_id in chat() docstring examples ([#2373](https://github.com/cognitedata/cognite-sdk-python/issues/2373)) ([787926e](https://github.com/cognitedata/cognite-sdk-python/commit/787926ed7d939e3ad51c9e83040541dff792ed35))

## [7.87.0](https://github.com/cognitedata/cognite-sdk-python/compare/v7.86.0...v7.87.0) (2025-10-15)


### Features

* add sort parameter to simulators API list and iteration methods ([#2355](https://github.com/cognitedata/cognite-sdk-python/issues/2355)) ([d21f9e3](https://github.com/cognitedata/cognite-sdk-python/commit/d21f9e3991834ed69bcf52c97f425f441a25acc1))
* **agents:** add support for client-side actions in agent chat ([#2350](https://github.com/cognitedata/cognite-sdk-python/issues/2350)) ([49dfb19](https://github.com/cognitedata/cognite-sdk-python/commit/49dfb19a929c284a10a9d930d84d5860a2fda40c))
* **capabilities:** Add support for Streams and Records ACLs ([#2366](https://github.com/cognitedata/cognite-sdk-python/issues/2366)) ([6b17c88](https://github.com/cognitedata/cognite-sdk-python/commit/6b17c88bec2e1eb840d6e8e9f9487287f1b32596))
* **data_modeling:** Support constraint and index state fields ([#2361](https://github.com/cognitedata/cognite-sdk-python/issues/2361)) ([996296d](https://github.com/cognitedata/cognite-sdk-python/commit/996296dd6cd5a7bcc3e4ffad75c4b582e0d9f531))
* **functions:** Add `last_called` field to Function dataclass. ([#2356](https://github.com/cognitedata/cognite-sdk-python/issues/2356)) ([3b3a6b5](https://github.com/cognitedata/cognite-sdk-python/commit/3b3a6b50e0fb9de9da09e83a825b42c875887fa6))
* **functions:** Relax handle validation ([#2357](https://github.com/cognitedata/cognite-sdk-python/issues/2357)) ([23ebe95](https://github.com/cognitedata/cognite-sdk-python/commit/23ebe9597644008b1ad25f3b1c05a17c6e0f2763))
* **simulators:** Add support for running simulations using revisions ([#2339](https://github.com/cognitedata/cognite-sdk-python/issues/2339)) ([dc76513](https://github.com/cognitedata/cognite-sdk-python/commit/dc765130663863cfd01d978869ed1357ef30bb7b))
* use compact encoding for json serialization ([#2368](https://github.com/cognitedata/cognite-sdk-python/issues/2368)) ([9b0d5b5](https://github.com/cognitedata/cognite-sdk-python/commit/9b0d5b5599d08e44d7fb5e6de70d4c7c34d67399))


### Bug Fixes

* **functions:** Fix bug in handler handle validation ([#2363](https://github.com/cognitedata/cognite-sdk-python/issues/2363)) ([d949a9a](https://github.com/cognitedata/cognite-sdk-python/commit/d949a9a999649f13e645bc7985aa98d1e59c1fca))


### Documentation

* add examples for filtering on special node properties (externalId, space) ([#2371](https://github.com/cognitedata/cognite-sdk-python/issues/2371)) ([86b1ecd](https://github.com/cognitedata/cognite-sdk-python/commit/86b1ecd3a4278dabf7436fd7958e025c81aca2f4))
* **simulators:** expose all simulator types in the simulators namespace ([#2362](https://github.com/cognitedata/cognite-sdk-python/issues/2362)) ([b156f5e](https://github.com/cognitedata/cognite-sdk-python/commit/b156f5e401fc12cf483ba627ab92590e6a83f7f5))

## [7.86.0](https://github.com/cognitedata/cognite-sdk-python/compare/v7.85.0...v7.86.0) (2025-10-02)


### Features

* **instances/search:** `operator` is now supported (AND/OR) ([#2344](https://github.com/cognitedata/cognite-sdk-python/issues/2344)) ([317439b](https://github.com/cognitedata/cognite-sdk-python/commit/317439b11f8459373137d3ffdff53dd86b155b1e))


### Bug Fixes

* **agents:** replace agentId with agentExternalId in chat API ([#2349](https://github.com/cognitedata/cognite-sdk-python/issues/2349)) ([d9bca80](https://github.com/cognitedata/cognite-sdk-python/commit/d9bca8081f17329ce332746b4126bc7699a7978f))
* **datapoints:** fix rare bug when instance ID time series would repo… ([#2348](https://github.com/cognitedata/cognite-sdk-python/issues/2348)) ([74bb53a](https://github.com/cognitedata/cognite-sdk-python/commit/74bb53a5b37374410bced4a91c65f00c2aac34b1))
* filters now accept DirectRelationReference as instance identifier ([#2334](https://github.com/cognitedata/cognite-sdk-python/issues/2334)) ([597f7ca](https://github.com/cognitedata/cognite-sdk-python/commit/597f7ca70493498a13dd3363c018d1c7fec3d887))
* **simulators:** make SimulatorModelRevision.get_data() return single item for consistency ([#2346](https://github.com/cognitedata/cognite-sdk-python/issues/2346)) ([6c3be3d](https://github.com/cognitedata/cognite-sdk-python/commit/6c3be3d4dfcf890a4624d7a3c9df8d01251ba17d))

## [7.85.0](https://github.com/cognitedata/cognite-sdk-python/compare/v7.84.0...v7.85.0) (2025-09-25)


### Features

* add debug support to DM APIs query/list/sync ([#2329](https://github.com/cognitedata/cognite-sdk-python/issues/2329)) ([d304cef](https://github.com/cognitedata/cognite-sdk-python/commit/d304cef27f0c9c83cd9d06dfdb10f1f2950f2eca))
* data classes for debug notices ([#2336](https://github.com/cognitedata/cognite-sdk-python/issues/2336)) ([4be6ca0](https://github.com/cognitedata/cognite-sdk-python/commit/4be6ca09bae1468884ecfb70793c6205efd711f2))
* **simulators:** Add support for model revision data ([#2268](https://github.com/cognitedata/cognite-sdk-python/issues/2268)) ([af56d56](https://github.com/cognitedata/cognite-sdk-python/commit/af56d569e97e442c46506690a125784db803bac4))


### Bug Fixes

* auto-load tzdata in pyodide ([#2343](https://github.com/cognitedata/cognite-sdk-python/issues/2343)) ([f0a6ed3](https://github.com/cognitedata/cognite-sdk-python/commit/f0a6ed376f4e96a8eb8e7937ba51340323844b15))
* do not throw UserWarning from SDK code ([#2341](https://github.com/cognitedata/cognite-sdk-python/issues/2341)) ([2e67d76](https://github.com/cognitedata/cognite-sdk-python/commit/2e67d764092ece70e2ea0e0d1dab15e958f3fc22))

## [7.84.0](https://github.com/cognitedata/cognite-sdk-python/compare/v7.83.1...v7.84.0) (2025-09-18)


### Features

* Add service principal API ([#2332](https://github.com/cognitedata/cognite-sdk-python/issues/2332)) ([10f3ea8](https://github.com/cognitedata/cognite-sdk-python/commit/10f3ea8087c569fff49cc13d53e796f15ee73551))
* add helper methods to access simulator quantities and units ([#2305](https://github.com/cognitedata/cognite-sdk-python/issues/2305)) ([0c16785](https://github.com/cognitedata/cognite-sdk-python/commit/0c16785ff2009747bd1d4f500a741d7ab19f1328))
* add pandas DataFrame conversion methods to SimulatorRoutineRevisionCore ([#2228](https://github.com/cognitedata/cognite-sdk-python/issues/2228)) ([de2f810](https://github.com/cognitedata/cognite-sdk-python/commit/de2f810ca019b22be47b10cfe3402d517f8d01db))
* **iam:** add support for attributes in groups create, groups list ([#2231](https://github.com/cognitedata/cognite-sdk-python/issues/2231)) ([3c0148e](https://github.com/cognitedata/cognite-sdk-python/commit/3c0148e7047c45f2ed16d5ee58e6ab9a496b26b7))
* **simint-alpha:** change mouthfull class names ([#2277](https://github.com/cognitedata/cognite-sdk-python/issues/2277)) ([15bc400](https://github.com/cognitedata/cognite-sdk-python/commit/15bc4001e2c310667092759856360ba7bc9f8ebd))
* **simulators:** Add created_time and simulation_time filters to simulation runs list method ([#2274](https://github.com/cognitedata/cognite-sdk-python/issues/2274)) ([e54c6eb](https://github.com/cognitedata/cognite-sdk-python/commit/e54c6eb4776e8f3879ef3db4ea1f2ca3e8ff0a8b))


### Bug Fixes

* DMS triggers tests: set explicit _with limit when referenced from select ([#2333](https://github.com/cognitedata/cognite-sdk-python/issues/2333)) ([f087e6d](https://github.com/cognitedata/cognite-sdk-python/commit/f087e6d185893388da39c3106e93d4203a5eb071))
* **documents:** stop paginating at limit ([#2331](https://github.com/cognitedata/cognite-sdk-python/issues/2331)) ([affcd1d](https://github.com/cognitedata/cognite-sdk-python/commit/affcd1d2b9b3edb092435a90c6e7e59718e4d9dc))
* make filters throw warning when used in a boolean context ([#2330](https://github.com/cognitedata/cognite-sdk-python/issues/2330)) ([66390e6](https://github.com/cognitedata/cognite-sdk-python/commit/66390e6046d7ea4a44791c84d39154de6fb3df72))
* **simint:** retrieve(..) overloads and enable mypy checks ([#2315](https://github.com/cognitedata/cognite-sdk-python/issues/2315)) ([05b164b](https://github.com/cognitedata/cognite-sdk-python/commit/05b164bcb2c6eff4a070e04b3d3ff1dd0f828630))


### Performance Improvements

* **functions:** Use exponential instead of constant backoff for FunctionCall:wait ([#2312](https://github.com/cognitedata/cognite-sdk-python/issues/2312)) ([ce24f0c](https://github.com/cognitedata/cognite-sdk-python/commit/ce24f0cad58387165867f0084f084be06f16a9e6))

## [7.83.1] - 2025-08-30
### Changed
- [beta] Agents API updated to beta maturity (SDK implementation remains alpha).

## [7.83.0] - 2025-08-28
### Added
- Add `timezone` as an optional param to the WorkflowScheduledTriggerRule.
- [alpha] Support for `created_time` and `simulation_time` filters in `client.simulators.runs.list()` to filter simulation runs by timestamp ranges.
- Added `get_quantities()` and `get_units()` methods to the `Simulator` class for easier access to simulator unit quantities and their units.

## [7.82.1] - 2025-08-28
### Fixed
- Fix documentation of files.upload_content. It does not support directories. Use more meaningful errors when the path is not a file.

## [7.82.0] - 2025-08-26
### Added
- Added support for specifying `max_text_size` in DMS text properties.

## [7.81.3] - 2025-08-26
### Added
- Added missing parameter `nonce` to the `FunctionScheduleWrite` method to allow passing
  a custom nonce.

## [7.81.2] - 2025-08-21
### Changed
- Attributes `run_time` and `simulation_time` are now automatically converted to timestamp format (when calling `to_pandas(...)`)

## [7.81.1] - 2025-08-20
### Fixed
- [alpha] Breaking change: fixed naming inconsistencies in simulators module. Renamed `SimulatorRunList` to `SimulationRunList` and `SimulatorRunDataList` to `SimulationRunDataList`

## [7.81.0] - 2025-08-19
### Added
- Support for external dependencies in simulator and simulator model revisions resources.

## [7.80.3] - 2025-08-17
### Added
- [alpha] Support for the `/ai/agents` API endpoint for chat.

## [7.80.2] - 2025-08-16
### Fixed
- Added missing parameter `description` to `DatapointSubscriptionUpdate` object such that it can be updated
  in the `client.time_series.subscriptions.update(...)` method.

## [7.80.1] - 2025-08-14
### Fixed
- Make CogniteAPIError.response_code non-nullable again, addressing a regression introduced in the previous version.

## [7.80.0] - 2025-08-11
### Added
- Emit project name in exceptions to make it easier to gather relevant context.

## [7.79.0] - 2025-08-01
### Changed
- [alpha] Breaking change: Filtering consistency in __call__ methods for simulator integrations, model and model revisions.

## [7.78.1] - 2025-08-01
### Changed
- Only emit counts for each status (successful, failed, unknown, skipped) in exception __str__ reprs. The actual
  underlying objects are still available through the `succesful`, `unknown`, `failed`, and `skipped` attributes.
### Fixed
- Fixes type annotations for Functions API. Adds new `FunctionHandle` type for annotating function handles.

## [7.78.0] - 2025-07-29
### Added
- Support for two-phase syncing of instances. See `sync_mode` and `backfill_sort` on the `NodeResultSet` class.
### Changed
- Improved error messages when using query-specific fields in sync, and vice versa.

## [7.77.3] - 2025-07-28
### Added
- Comprehensive documentation for the simulators API endpoints

### Changed
- Consistency improvements across the simulators API namespace

## [7.77.2] - 2025-07-25
### Added
- Agents now maintains all properties returned from the API when using the `.load(...)` and `.dump(...)` methods.
  Similarly, you can load an `AgentUpsert` from a `dict`/`YAML`/`JSON` object using the `AgentUpsert.load(...)` method
  and all properties will be sent to the API.

## [7.77.1] - 2025-07-23
### Added
- Added new `agentsAcl` capability.

## [7.77.0] - 2025-07-17
### Added
- Support for the `/models/statistics` API endpoints with methods `client.data_modeling.statistics.project()`,
  `client.data_modeling.statistics.spaces.list()`, and `client.data_modeling.statistics.spaces.retrieve(...)`.

## [7.76.1] - 2025-07-12
### Added
- [alpha] Support for the `/ai/agents` API endpoint for upsert, retrieve, list and delete.

## [7.76.0] - 2025-06-25
### Added
- When ingesting datapoints, `insert_dataframe` now accepts instance IDs as column names when `instance_id_headers` is `True`. Note, in th next major release of the SDK, the behaviour of the column names will change and the ID type of the column will be determined based on the type of the column name. E.g. if the column name is of type `NodeId` it will automatically be interpreted as instance ID.

## [7.75.3] - 2025-06-25
### Added
- Added new `appConfigAcl` capability.

## [7.75.2] - 2025-06-05
### Fixed
- The `client.raw.rows.retrieve_dataframe` method now has a new parameter `infer_dtypes` that allows
  you to not infer the data types of column types in the returning dataframe.

## [7.75.1] - 2025-05-15
### Fixed
- Fixes missing `instance_id` field in `Document` class returned from `client.documents.list()` and `client.documents.search()`.

## [7.75.0] - 2025-04-22
### Added
- Support for data modeling query set operations - union, unionAll, and intersection
- Support for the `/simulators/logs` API endpoint.
- Support for the `/simulators/routines` and `/simulators/routines/revisions` API endpoints.
- Support for the `/simulators/models` and `/simulators/models/revisions` API endpoints.
- Support for the `/simulators` and `/simulators/integration` API endpoints.
### Fixed
- Fixes for type annotations for Functions API

## [7.74.5] - 2025-04-08
### Fixed
- Empty datapoint subscriptions may return timeSeriesCount=None. This is now handled.

## [7.74.4] - 2025-04-08
### Fixed
- When iterating datapoints, object aggregates `min_datapoint` and `max_datapoint` no longer raise
  `ValueError: Unsupported aggregate` (used to require `include_status` to be explicitly passed.)

## [7.74.3] - 2025-04-04
### Changed
- Removes beta header from postgres gateway APIs.
- Removes "beta" warning from postgres gateway APIs.
### Added
- Adds `PostgresGatewayAcl` to postgres gateway ACLs.

## [7.74.2] - 2025-04-02
### Fixed
- When loading a Workflow version from dict, no longer gives a `400` when calling
  `client.workflows.versions.upsert(...)`. For example the following workflow version can now be upserted:
```python
WorkflowVersionUpsert.load({
    "workflowExternalId": "my_workflow", "version": 1,
    "workflowDefinition": {
      "tasks": {
        "externalId": "task1",
        "type": "function",
        "parameters": {"function": {"externalId": "myFunction"}}}
    }
})
```

## [7.74.1] - 2025-04-01
### Fixed
- When iterating through datapoints, any instance IDs used would max out after 100k values.

## [7.74.0] - 2025-04-01
### Added
- Support for new (object) datapoint aggregates `min_datapoint` and `max_datapoint`.

## [7.73.9] - 2025-03-25
### Fixed
- The `transformation.source/destinationOidcCredentials.scope` is no longer required when creating a Transformation.

## [7.73.8] - 2025-03-21
### Fixed
- Functions: Removed `"py38"` from list of valid runtimes for Functions in docstrings and type annotations. Runtime `"py38"` was removed in the API in October 2024.

## [7.73.7] - 2025-03-14
### Fixed
- When RestSource for hosted extractors were updated, the authentication and ca_certificate objects were omitted. This is now fixed.

## [7.73.6] - 2025-03-10
### Fixed
- An issue with `client.data_modeling.instances.aggregates(..., filter=my_filter)` no longer raises a `KeyError` if you
  have a filter that returns no results.

## [7.73.5] - 2025-02-26
### Fixed
- The `client.data_modeling.instances.aggregate/search()` methods now correctly returns maximum, 1000, results when setting
  the `limit` parameter to `None`, `-1`, or `math.inf`.

## [7.73.4] - 2025-02-24
### Fixed
- An issue with `DatapointsAPI.retrieve_latest` and usage of `instance_id` when using `ignore_unknown_ids=True`
  and *any type* of identifier was not found (no longer raises `TypeError`).

## [7.73.3] - 2025-02-07
### Added
- Listable property types for containers in Data Modeling now accept `max_list_size`.

## [7.73.2] - 2025-02-05
### Fixed
- An edge case where instance IDs in failing requests would not be reported in the error attributes `unknown`
  or `failed`.
### Changed
- Set the limit for create, update, and delete endpoints for postgres gateway users to 1.

## [7.73.1] - 2025-01-23
### Fixed
- Data Workflows hotfix: mark `useTransformationCredentials` as optional.

## [7.73.0] - 2025-01-22
### Added
- Data Workflows: Support for `useTransformationCredentials` for the transformations task. This allows running
  transformation tasks with pre-configured client credentials.

## [7.72.2] - 2025-01-20
### Fixed
- Updating a Kafka or MQTT source with a write object in `mode="replace"` no longer raises a `CogniteAPIError` with
  422 status code.

## [7.72.1] - 2025-01-14
### Fixed
- Data Modeling container type Enum now dumps correctly and no longer camelCases the user-defined values.

## [7.72.0] - 2025-01-14
### Added
- Document Summary and Document Question Answering endpoints from the AI API.

## [7.71.4] - 2025-01-09
### Changed
- Update classes accepting instance_id now raise when id/external_id are also given.
### Added
- All update classes warn when external_id is ignored (when id is also given, it takes precedence)

## [7.71.3] - 2025-01-09
### Added
- `ResultSetExpression` now support the `skip_already_deleted` flag.

## [7.71.2] - 2025-01-07
### Added
- Instance ID is now supported for `retrieve_latest` in the datapoints API.
### Fixed
- Using `retrieve_latest` with `ignore_unknown_ids=True` could raise KeyError if at least one
  time series were missing and any of the non-missing did not have `external_id` set.
- Using `retrieve_latest` with `ignore_unknown_ids=True` could yield mixed-up results if at least one
  time series were missing and and any of the non-missing were a duplicated time series (with an individually specified (and different) setting). This will now raise a RuntimeError.

## [7.71.1] - 2025-01-07
### Fixed
- Version checker (stopped working after 5.3.1 due to subtle package naming change)

## [7.71.0] - 2025-01-06
### Added
- Support for InstanceReferences filter for Data Modeling

## [7.70.7] - 2024-12-20
### Fixed
- Passing a valid but empty string as external_id no longer raises an error for certain SDK methods

## [7.70.6] - 2024-12-14
### Fixed
- Updating a Sequence and repeating existing columns no longer raises a `CogniteDuplicatedError`.

## [7.70.5] - 2024-12-12
### Fixed
- Upserting a Sequence with columns no longer silently skips the columns, but instead updates them as intended.

## [7.70.4] - 2024-12-11
### Fixed
- Added missing `diagramParsingACl` to capabilities.

## [7.70.3] - 2024-12-11
### Fixed
- Aggregation requests with custom properties, like a metadata key, are no longer converted to camelCase
  automatically.

## [7.70.2] - 2024-12-04
### Fixed
- Retrieving `ExtractionPipeline` no longer raises a `KeyError` if any of the piplines have a contact with missing fields.

## [7.70.1] - 2024-12-04
### Fixed
- Fix `workflows.executions.retrieve_detailed` type for `SimulationInputOverride` to allow for `None` value for `unit`.

## [7.70.0] - 2024-12-02
### Added
- Workflow support for "simulation" task type.

## [7.69.4] - 2024-12-02
### Added
- An IsNull filter has been added for use in Data Modeling.

## [7.69.3] - 2024-12-02
### Added
- API endpoints currently accepting relative time strings like `2d-ago` now support a forward-looking syntax, e.g. `2w-ahead` or `15m-ahead`.
### Fixed
- Revoking sessions through `client.iam.sessions.revoke` no longer raises an API error for very large payloads


## [7.69.2] - 2024-11-28
### Improved
- Handle conversion of instance lists like NodeList to pandas DataFrame in scenarios where: a) properties are expanded
  into columns, b) the view ID prefix has be removed and c) one or more user properties have a naming conflict with
  base properties. This no longer raises a documented error by pandas, but gives a warning instead.

## [7.69.1] - 2024-11-27
### Fixed
- Convenience methods for `TimeSeries` (defined through Data Modeling with `instance_id`) now works as
  intended: `count`, `latest` and `first`.

## [7.69.0] - 2024-11-23
### Added
- Synthetic Datapoints API has better support for `instance_id`. Previously you had to specify these directly
  in the expression(s), but now you can use the `variables` parameter to more easily substitute the time series
  identifiers directly into the expression(s).

## [7.68.0] - 2024-11-22
### Added
- New methods: `WorkflowTriggerAPI.[list, list_runs]`
- `WorkflowAPI.upsert` now supports upserting multiple.
- `WorkflowAPI.retrieve` now supports retrieving multiple.
- `WorkflowVersionAPI.upsert` now supports upserting multiple.
- `WorkflowVersionAPI.retrieve` now supports retrieving multiple.
- `WorkflowTriggerAPI.delete` now supports deleting multiple.
- Missing field `last_updated_time` for `Workflow`.
- Missing fields `last_updated_time` and `created_time` for `WorkflowVersion`.
### Deprecated
- `WorkflowTriggerAPI.get_triggers` is now deprecated in favor of `WorkflowTriggerAPI.list`
- `WorkflowTriggerAPI.get_trigger_run_history` is now deprecated in favor of `WorkflowTriggerAPI.list_runs`
### Fixed
- Listing the history of (workflow trigger) runs now work as expected for all external_ids (properly URL encoded).

## [7.67.4] - 2024-11-21
### Fixed
- Creating a `CogniteClient` no longer gives a `UserWarning` for private link projects.

## [7.67.3] - 2024-11-20
### Fixed
- Fixed wrong url paths for `client.hosted_extractors.jobs.[list_logs, list_metrics]`

## [7.67.2] - 2024-11-19
### Added
- Instance ID is now supported for DatapointsSubscriptionsAPI (`client.time_series.subscriptions`)

## [7.67.1] - 2024-11-19
### Added
- Workflow triggers support metadata field
### Fixed
- Workflow description is optional

## [7.67.0] - 2024-11-19
### Added
- Convenience method `from_alias` to the UnitsAPI (`client.units.from_alias`) to help with looking up
  units by their aliases (similarity search is supported).

## [7.66.1] - 2024-11-18
### Removed
- The Core Data Model (v1) is now considered stable and the alpha warning has been removed.
- Usage of `instance_id` in the FilesAPI is considered stable and the alpha warning has been removed.

## [7.66.0] - 2024-11-15
### Added
- User's trying to access a CDF project they do not have access to, will now be met with a more helpful
  exception: `CogniteProjectAccessError` will be raised and accessible projects on the given cluser will
  be listed, rather than just "401 - Unauthorized".

## [7.65.1] - 2024-11-14
### Added
- Workflows now support data sets

## [7.65.0] - 2024-11-13
### Added
- DatapointsAPI now support iteration like most other APIs: `for dps in client.time_series.data(...)`.
  You may control memory usage by specifying how many time series to fetch in parallel with the
  `chunk_size_time_series` parameter, and datapoints with `chunk_size_datapoints`.

## [7.64.14] - 2024-11-12
### Added
- [Feature Preview - beta] Adding data modeling triggers support for data workflows.

## [7.64.13] - 2024-11-12
### Added
- Added new `SAPWriteback` and `SAPWritebackRequests` capabilities.

## [7.64.12] - 2024-11-12
### Fixed
- `FunctionSchedulesAPI.__call__()` calls `FunctionSchedulesAPI.list()` instead of `APIClient._list_generator()`.
  (The latter relied on pagination, which was not implemented by `/schedules/list`).

## [7.64.11] - 2024-11-12
### Added
- [Feature Preview - alpha] Support for `PostgresGateway` `Tables` `client.postegres_gateway.tables`.

## [7.64.10] - 2024-11-12
### Fixed
- [Feature Preview - alpha] Updated `PostgresGateway` `Users` `client.postegres_gateway.users` to changes in the API.

## [7.64.9] - 2024-11-12
### Fixed
- Fixed an IndexError that could be raised in an edge cases where datapoints methods should return None.

## [7.64.8] - 2024-11-06
### Fixed
- Made `compression` and `encoding` of hosted extractor job formats optional to conform with the API.

## [7.64.7] - 2024-11-04
### Fixed
- Set batch size to 10 for `create` and `update` of hosted extractor jobs, destinations, sources and mappings
  to avoid hitting the API limits.

## [7.64.6] - 2024-11-02
### Added
- Data modeling filters now support the use of `NodeId` (and `EdgeId`) directly.

## [7.64.5] - 2024-11-01
### Fixed
- The `client.functions.schedules.create` method no longer mutates the input `FunctionScheduleWrite` object.

## [7.64.4] - 2024-11-01
### Fixed
- Data Workflows: apply more robust path parameter encoding.

## [7.64.3] - 2024-11-01
### Fixed
- Removed superfluous properties from authentication subclass read objects

## [7.64.2] - 2024-10-31
### Fixed
- `HostedExtractor` REST source `authentication` property updated to follow API change.

## [7.64.1] - 2024-10-30
### Fixed
- Loading `HostedExtractor` class `RestSourceWrite` no longer requires the optional `scheme` parameter.

## [7.64.0] - 2024-10-28
### Added
- New instance inspection endpoint `client.data_modeling.instances.inspect` enabling easy reverse
  lookup to find which views and containers they have data in.

## [7.63.11] - 2024-10-26
### Fixed
- The `/context/diagram/` endpoints are now retried on 5xx and 429 errors.

## [7.63.10] - 2024-10-22
### Fixed
- The Not() filter now only accepts a single filter (and no longer silently ignores the rest).
- The And(), Or() and Not() filter now requires at least one argument.

## [7.63.9] - 2024-10-21
### Added
- Filters can now be combined using `And` and `Or` by using the operators `&` and `|`.
- Filters can now be negated by using the `~` operator (instead of using the `Not` filter)

## [7.63.8] - 2024-10-21
### Fixed
- Data Workflows: workflow external ID and version are now URL encoded to allow characters like `/`  when calling `workflows.executions.run`

## [7.63.7] - 2024-10-18
### Fixed
- Calling `cognite_client.data_modeling.instances(..., chunk_size=False, include_typing=False)` no longer raises a
  `TypeError`.

## [7.63.6] - 2024-10-17
### Fixed
- Files, or other resources with geo.location data, created long ago before the current API restriction(s) were in-place
  now load as UnknownCogniteObject, rather than throwing an exception (typically `KeyError`).

## [7.63.5] - 2024-10-15
### Fixed
- Added missing parameter `notification_config` to `ExtractionPipeline`.

## [7.63.4] - 2024-10-14
### Fixed
- Using `OAuthDeviceCode.load` now includes the missing parameters `oauth_discovery_url`, `clear_cache`, and `mem_cache_only`.
- All unknown parameters to `OAuthDeviceCode.load` are now passed on as `token_custom_args`.

## [7.63.3] - 2024-10-13
### Fixed
- NodeList and EdgeList (and subclasses) now support using `.get` with an `external_id` as a shortcut over
  using `instance_id`. When the `external_id` is ambiguous (non-unique, multiple spaces), a ValueError
  is raised. Thus, using `external_id` is no longer deprecated.

## [7.63.2] - 2024-10-11
### Fixed
- Setting up interactive `OAuthInteractive` sessions no longer raises `TypeError` as the lower bound for the `msal`
  dependency has been increased to `1.31`.

## [7.63.1] - 2024-10-10
### Fixed
- [Feature Preview - alpha] Dumping `HostedExtractor` `Job` and `Source` data classes creates valid JSON/YAML
  even when unknown fields are present.

## [7.63.0] - 2024-10-10
### Removed
- Dropped support for Python 3.8 and 3.9.

## [7.62.8] - 2024-10-07
### Added
- [Feature Preview - alpha] Support for `PostgresGateway` `Users` `client.postegres_gateway.users`.

## [7.62.7] - 2024-10-07
### Fixed
- Several bugfixes for the filter `InAssetSubtree`:
  - No longer causes `CogniteAPIError` when used, by accepting a list of values rather than a single value.
  - Loading via `Filter.load` now works as expected (a regression introduced in 7.38.3).

## [7.62.6] - 2024-09-27
### Fixed
- Instances with a single property no longer fail `to_pandas()` with `TypeError`, when using `expand_properties=True`.

## [7.62.5] - 2024-09-26
### Added
- Add new `client.workflows.triggers.upsert`, this allows upserts of triggers.
### Deprecated
- Deprecate `client.workflows.triggers.create`, as its functionality is covered by the new `client.workflows.triggers.upsert`

## [7.62.4] - 2024-09-25
### Fixed
- In the CoreModel, `client.data_classes.data_modeling.cdm` the fields `isUploaded` and `uploadedTime` in
  `CogniteFile` are  now considered read-only

## [7.62.3] - 2024-09-24
### Added
- [Feature Preview - alpha] Support for `Kafka` and `Rest` sources in `client.hosted_extractors.sources`.

## [7.62.2] - 2024-09-24
### Added
- [Feature Preview - alpha] Support for `client.hosted_extractors.mappings`.

## [7.62.1] - 2024-09-23
### Changed
- Support for `OAuthDeviceCode` now supports non Entra IdPs

## [7.62.0] - 2024-09-19
### Added
- All `update` methods now accept a new parameter `mode` that controls how non-update objects should be
  interpreted. For example, should we do a partial update or a full replacement.

## [7.61.1] - 2024-09-19
### Added
- [Feature Preview - alpha] Support for `client.hosted_extractors.jobs`.

## [7.61.0] - 2024-09-18
### Changed
- TimeSeriesAPI and DatapointsAPI support for `instance_id` reaches general availability (GA).
### Added
- `instance_id` can now be used freely alongside `id` and `external_id`, and is now accepted by
  retrieve/retrieve_array/retrieve_dataframe.
- `instance_id` now works in `to_pandas` methods, with fallbacks on `external_id` and `id`.
### Fixed
- A bug caused all datapoints objects to load an empty instance_id.

## [7.60.6] - 2024-09-17
### Fixed
- Fixed bug in `replace` upsert mode which caused objects to not be cleared.

## [7.60.5] - 2024-09-17
### Changed
- Remove beta notice on the Data Workflows `WorkflowTriggerAPI`

## [7.60.4] - 2024-09-15
### Added
- Fix bug in column name remapping for `TypedInstance.to_pandas()`

## [7.60.3] - 2024-09-14
### Changed
- The Core Model and Extractor Extension (`cognite.client.data_classes.data_modeling.cdm/extractor_extension`) are
  now implemented as composition and no longer inherits from each other. This is to reflect the underlying API.

## [7.60.2] - 2024-09-14
### Added
- [Feature Preview - alpha] Support for `client.hosted_extractors.destinations`.

## [7.60.1] - 2024-09-13
### Fixed
- LocationFiltersACl.Scope.SpaceID changed to ID

## [7.60.0] - 2024-09-12
### Changed
- Some changes to the typed instances functionality in the data modeling client
  - The `TypedNode`, `TypedEdge`, etc. classes are moved from `data_classes.data_modeling.typed_instances` to `data_classes.data_modeling.instances`
  - The `properties` attribute on `TypedNode`/`TypedEdge` now return data
  - The `sources` attribute on `TypedNodeApply`/`TypedEdgeApply` now returns data

## [7.59.3] - 2024-09-12
### Fixed
- JSONDecodeError can no longer be raised in environments where simplejson is used instead of built-in json.

## [7.59.2] - 2024-09-12
### Fixed
- A bug in `client.sequences.data.retrieve_dataframe(...)` where passing a column to `column_external_ids` caused a TypeError.

## [7.59.1] - 2024-09-12
### Fixed
- Creating a function using files dated before 1980 no longer raises ValueError,
  by overriding the timestamps to 1980-01-01.

## [7.59.0] - 2024-09-12
### Added
- Added `ignore_unknown_ids` to `client.files.delete`.

## [7.58.8] - 2024-09-10
### Added
- Added missing `WorkflowTriggerCreateList` to `cognite.client.data_classes.workflows`.

## [7.58.7] - 2024-09-06
### Changed
- [Feature Preview - alpha] Updated the `Core Model` and added `ExtractorExtension` model handling of the reserved
  property names `type` and `version` (`cognite.client.data_classed.data_modeling.cdm` and
  `cognite.client.data_classed.data_modeling.extractor_extension`). Now, these properties are prefixed with
  the original view external id instead of suffixed with underscore. For example, `CogniteAsset` now has
  `asset_type` instead of `type_` attribute. This is to avoid confusion with the node type, which is
  the `type` attribute.

## [7.58.6] - 2024-09-05
### Fixed
- Data modeling convenience filter `SpaceFilter` now allows listing of global nodes by using `equals`
  (when a single space is requested (requirement)). This also affects the `space` parameter to e.g.
  `client.data_modeling.instances.list(...)`

## [7.58.5] - 2024-09-04
### Added
- Data modeling filters now support properties that are lists.
### Fixed
- Read-only properties on CogniteAssetApply (root, path and last_updated_time) are now removed.

## [7.58.4] - 2024-09-03
### Fixed
- The deserialization `datetime` properties in `TypedNode`/`TypedEdge` now correctly handles truncated milliseconds.

## [7.58.3] - 2024-09-03
### Fixed
- The parameter `query` is now optional in `client.data_modeling.instances.search(...)`.

## [7.58.2] - 2024-09-03
### Added
- [Feature Preview - alpha] Support for `client.hosted_extractors.sources`.

## [7.58.1] - 2024-09-03
### Fixed
- [Feature Preview - beta] data workflows: `workflowExecutionId` in `cognite.client.data_classes.workflows.WorkflowTriggerRun`
 can be null or missing, as according to the API spec.

## [7.58.0] - 2024-09-03
### Added
- Data Workflows: add support for `SubworkflowReferenceParameters` subworkflow task type. Allowing embedding other workflows into a workflow.

## [7.57.0] - 2024-09-03
### Added
- Add a `load` method to CogniteClient, ClientConfig, and CredenitalProvider (and all it's subclasses).
- Add `apply_settings` method to `global_config` to pass in a dict of settings

## [7.56.0] - 2024-09-02
### Added
- Support for referencing files by instance id when running diagrams.detect

## [7.55.2] - 2024-08-29
### Fixed
- Turn workflow_orchestration into data_workflows and add trigger doc, fix attribute names in data classes

## [7.55.1] - 2024-08-29
### Fixed
- Missing exports for workflow triggers

## [7.55.0] - 2024-08-27
### Added
- Support for creating a session using a one-shot token in the `client.iam.session.create` method.
- Parameter `nonce` to the `client.functions.call()` and `client.workflow.executions.run()` methods to allow passing
  a custom nonce instead of letting the SDK generate it from your current credentials.

## [7.54.19] - 2024-08-27
### Added
- [Feature Preview - beta] Support for `client.workflows.triggers`.

## [7.54.18] - 2024-08-26
### Added
- When retrieving datapoints, `instance_id` is now set on the objects (for time series created
  through Data Modelling).

## [7.54.17] - 2024-08-22
### Added
- [Feature Preview]  Added `ExtractorExtension` model of the Core Model.

## [7.54.16] - 2024-08-22
### Added
- Added new LocationFiltersAcl capability.

## [7.54.15] - 2024-08-21
### Fixed
- [Feature Preview]  Updated the Core Model to latest version.

## [7.54.14] - 2024-08-19
### Fixed
- [Feature Preview - alpha] fix `files.upload_content`, `files.upload_content_bytes` and
  `files.multipart_upload_content_session`

## [7.54.13] - 2024-08-13
### Added
- [Feature Preview - alpha] Support for `instanceId` in the `client.files.retrieve`, `client.files.retrieve_multiple`,
  `client.files.update`, `client.files.retrieve_download_urls`, `client.files.download_bytes`, `client.files.download_to_path`,
  `client.files.download`.
- [Feature Preview - alpha] Add three new methods for uploading content: `client.files.upload_content`,
  `client.files.upload_content_bytes`, `client.files.multipart_upload_content_session`.

  This is an experimental feature and may change without warning.

## [7.54.12] - 2024-08-08
### Fixed
- NodeList and EdgeList (and subclasses) now expects an instance ID, `(space, external_id)` in the `.get` method.
  Using just an `external_id` is still possible, but deprecated as it is ambiguous in the absence of the space
  identifier, and will just return the last matching instance (as previously).
- SpaceList.get now works and expects a space identifier in the `.get` method.

## [7.54.11] - 2024-07-26
### Fixed
- Creating a Group with an `UnknownAcl` supported by the API no longer raises a client-side `ValueError` after
  successfully creating the group.

## [7.54.10] - 2024-07-26
### Changed
- Added option to add last_updated_time to the index of client.raw.rows.retrieve_dataframe.

## [7.54.9] - 2024-07-22
### Changed
- [Feature Preview] Updated the Core Model to require keyword arguments for all classes and include
  docstring.

## [7.54.8] - 2024-07-22
### Added
- The method `client.functions.schedules.retrieve` now accepts the missing parameter `ignore_unknown_ids` as well
  as retrieving multiple schedules at once.
- The method `client.functions.schedules.create` now supports creating using a `FunctionScheduleWrite` object.

### Changed
- When creating a new function schedule without specifying `description`, the default value is now
  correctly set to `None` instead of `""`.

## [7.54.7] - 2024-07-22
### Fixed
- The method `client.three_d.models.update` no longer accepts `ThreeDModelWrite` as this will raise a `ValueError`.
- The method `client.three_d.models.create` now supports creating multiple models with different metdata fields
  in a single call.

## [7.54.6] - 2024-07-19
### Fixed
- In the data classe, `NodeApply` and `EdgeApply` the argument `camel_case=False` is now
  respected in `.dump()`.

## [7.54.5] - 2024-07-19
### Changed
- [Feature Preview] Updated the Core Model to the newest version released on July 12th, 2024. The
  introduction of the `Cognite` prefix for all classes.

## [7.54.4] - 2024-07-19
### Changed
- Instance classes like `Node` and `NodeList` now expand properties by default in notebook-like environments.

## [7.54.3] - 2024-07-18
### Added
- [Feature Preview] Support for `enum` as container property type in the data modeling APIs. Note that this is not
  yet supported in the API, and is an experimental feature that may change without warning.

## [7.54.2] - 2024-07-16
### Fixed
- A bug in the list method of the RelationshipsAPI that could cause a thread deadlock.

## [7.54.1] - 2024-07-15
### Fixed
- Calling `client.functions.retrieve` or `client.functions.delete` with more than 10 ids no longer
  raises a `CogniteAPIError`.
- Iterating over functions using `client.functions` or `client.functions(...)` no longer raises a `CogniteAPIError`.
### Added
- Added missing filter parameter `metadata` to `client.functions.list`.
### Changed
- When creating a new function without specifying `description` or `owner`, the default values are now
  correctly set to `None` instead of `""`.

## [7.54.0] - 2024-07-12
### Added
- In the `client.data_modeling.instances` the methods `.search`, `.retrieve`,`.list`, `.query`, and `.sync` now
  support the `include_typing` parameter. This parameter is used to include typing information in the response,
  that can be accessed via the `.typing` attribute on the result object.

## [7.53.4] - 2024-07-11
### Added
- `FilesAPI.upload_bytes` and `FilesAPI.upload` are updated to be compatible with Private Link projects.

## [7.53.3] - 2024-07-11
### Added
- [Feature Preview - alpha] Support for `instanceId` in the `client.time_series` `.retrieve`, `.retrieve_multiple`,
  and `.update` methods. This is an experimental feature and may change without warning.

## [7.53.2] - 2024-07-03
### Fixed
- If you derived from `TypedNode` or `TypedEdge`, and then derived the `load` method would not include the parent
  class properties. Same if you used multiple inheritance. This is now fixed.
### Added
- [Feature Preview - alpha] Core Model, available `cognite.client.data_classes import cdm`.

## [7.53.1] - 2024-07-02
### Fixed
- In the new `retrieve_nodes` and `retrieve_edges` methods in the `client.data_modeling.instances` module, if you
  give the identifier of a single node or edge, you will now get a single `TypedNode` or `TypedEdge` instance back.

## [7.53.0] - 2024-07-02
### Added
- New classes `TypedNode` and `TypedEdge` (in addition to `TypedNodeApply` and `TypedEdgeApply`) to be used as
  base classes for user created classes that represent nodes and edges with properties in a specific view. For example,
  is you have a view `Person` with properties `name` and `age`, you can create a class `Person` that inherits from
  `TypedNode` and add properties `name` and `age` to it. This class can then be used with the
  `client.data_modeling.instances.retrieve(..)`, `.apply(...)`, `.list(...)` and `.search(...)` methods.

## [7.52.3] - 2024-06-27
### Added
- Added `partitions` parameter to `retrieve_dataframe()` method of the `RawRowsAPI`.

## [7.52.2] - 2024-06-26
### Added
- Alpha feature: `client.time_series.data` support for `instance_id` in `insert`, `insert_multiple`,
  `delete`, and `retrieve` methods. This is an experimental feature and may change without warning.

## [7.52.1] - 2024-06-26
### Fixed
- Calling `.extend` on a `NodeListWithCursor` or `EdgeListWithCursor` no longer raises a `TypeError`.

## [7.52.0] - 2024-06-19
### Added
- Support the `immutable` flag on container/view properties

## [7.51.1] - 2024-06-18
### Added
- Added support for serializing Node/Edge properties of type `list` of `NodeId` and `DirectRelationReference`,
  `date`, `datetime` and list of `date` and `datetime` to `json` format.

## [7.51.0] - 2024-06-16
### Added
- Support for iterating over `Functions`, `FunctionSchedules`, `DatapointSubscriptions`, `Transformations`,
  `TransformationSchedules`, `TransformationNotifications`, `ExtractionPipelines`, `Workflows`, `WorkflowVersions`.

## [7.50.0] - 2024-06-14
### Changed
- DatapointsAPI support for timezones and calendar-based aggregates reaches general availability (GA).
### Deprecated
- The function `DatapointsAPI.retrieve_dataframe_in_tz` is deprecated. Use the other retrieve methods instead
  and pass in `timezone`.

## [7.49.2] - 2024-06-12
### Fixed
- Converting rows (`RowList` and `RowListWrite`) to a pandas DataFrame no longer silently drops rows that do not have
  any columnar data.

## [7.49.1] - 2024-06-11
### Fixed
- Fixes resetting dataSetId to None in a ThreeDModelUpdate.

## [7.49.0] - 2024-06-05
### Added
- `WorkfowExecutionAPI.list` now allows filtering by execution status.

## [7.48.1] - 2024-06-04
### Fixed
- A bug introduced in `7.45.0` that would short-circuit raw datapoint queries too early when a lot of time series was
  requested at the same time, and `include_outside_points=True` was used (empty cursor are to be expected).

## [7.48.0] - 2024-06-04
### Changed
- Mark Data Workflows SDK implementation as Generally Available.

## [7.47.0] - 2024-06-04
### Added
- Support for retrieving `Labels`, `client.labels.retrieve`.

## [7.46.2] - 2024-06-03
### Added
- Added option for silencing `FeaturePreviewWarnings` in the `cognite.client.global_config`.

## [7.46.1] - 2024-05-31
### Fixed
- Pyodide issue related to missing tzdata package.

## [7.46.0] - 2024-05-31
### Added
- `RawRowsAPI.insert_dataframe` now has a new `dropna` setting (defaulting to True, as this would otherwise raise later).

## [7.45.0] - 2024-05-31
### Added
- DatapointsAPI now support `timezone` and new calendar-based granularities like `month`, `quarter` and `year`.
  These API features are in beta, and the SDK implementation in alpha, meaning breaking changes can
  occur without warning. Set beta header to avoid warning. Users of `retrieve_dataframe_in_tz` should
  consider preparing to upgrade as soon as the features reach general availability (GA).

## [7.44.1] - 2024-05-29
### Added
- Missing parameter `timeout` to `client.transformations.preview`.

## [7.44.0] - 2024-05-29
### Added
- New utility function `datetime_to_ms_iso_timestamp` in `cognite.client.utils` to convert a datetime object
  to a string representing a timestamp in the format expected by the Cognite GraphQL API.

## [7.43.6] - 2024-05-27
### Improved
- JSON is no longer attempted decoded when e.g. expecting protobuf, which currently leads to a small performance
  improvement for datapoints fetching.

## [7.43.5] - 2024-05-22
### Fixed
- Transformation schemas no longer raise when loaded into its resource type.

## [7.43.4] - 2024-05-20
### Fixed
- The data modeling APIs (Views, Containers, Data Models and Spaces) limits for create, retrieve, delete,
  and list were not matching the API spec, causing the SDK to wrongly split large calls into too few requests.
  This means that the SDK will no longer raise a `CogniteAPIError` if you, for example, try to delete
  more than 100 containers in a single method call.

## [7.43.3] - 2024-05-15
### Fixed
- Identity providers that return `expires_in` as a string no longer causes `TypeError` when authenticating.

## [7.43.2] - 2024-05-10
### Fixed
- In containers, `PropertyType` `Text` required parameter `collation` is now optional when `load()`ing, matching the API spec.

## [7.43.1] - 2024-05-10
### Fixed
- `RawRowsAPI.insert()` silently ignored rows of type `RowWriteList`.

## [7.43.0] - 2024-05-09
### Added
- Added new data classes to the contextualization module to simplify configuring diagram detect options: `DiagramDetectConfig`,`ConnectionFlags`, `CustomizeFuzziness`, `DirectionWeights`.
- `DiagramsAPI.detect()` method's parameter `configuration` now also accepts `DiagramDetectConfig` instances.

## [7.42.0] - 2024-05-06
### Changed
- Breaking change: the `workflows.executions.cancel` method now only allows cancelling one execution at a time to reflect its non-atomic operation.

## [7.41.1] - 2024-05-06
### Fixed
- An edge case when a request for datapoints from several hundred time series (with specific finite limits) would return
  more datapoints than the user-specified limit.

## [7.41.0] - 2024-04-30
### Added
- Support for Status Codes in the DatapointsAPI and DatapointSubscriptionsAPI reaches General Availability (GA).
  - You can read more in the Cognite Data Fusion developer documentation: [Status Codes reference](https://developer.cognite.com/dev/concepts/reference/quality_codes/).

## [7.40.2] - 2024-04-30
### Fixed
- `InAssetSubtree` is no longer (mistakenly) accepted as a time series filter.

## [7.40.1] - 2024-04-30
### Fixed
- Deleting multiple Datapoint Subscriptions now work as expected.

## [7.40.0] - 2024-04-30
### Added
- Datapoint Subscriptions now support status codes.

## [7.39.0] - 2024-04-25
### Added
- Support for internally managed groups (inside CDF, as opposed to the external identity provider).

## [7.38.3] - 2024-04-25
### Improved
- The classes `WorkflowUpsert`, `Filter`, `Query`, `Node`, `Edge`, `Container`, `Document`, and
  `Transformation` which are used for parsing API responses were not handling adding new parameters in
  the API correctly. These are now future-proofed.

## [7.38.2] - 2024-04-24
### Added
- Added new parameter `function_external_id` to `FunctionScheduleAPI.create` as a convenience to the user. Note
  that schedules must be attached to a Function by (internal) ID, so a lookup is first done on behalf of the user.

## [7.38.1] - 2024-04-23
### Added
- Added missing `partitions` parameter to `list()` and `__call__()` methods for `FilesAPI`.

## [7.38.0] - 2024-04-22
### Added
- Support for `workflows.executions.retry`

## [7.37.4] - 2024-04-22
### Improved
- Enabled automatic retries on Data Workflows POST endpoints

## [7.37.3] - 2024-04-18
### Improved
- Minor quality of life change for comparing capabilities involving `DataModelInstancesAcl.WRITE_PROPERTIES`; any
  ACL already covered by `WRITE` will not be reported as missing.

## [7.37.2] - 2024-04-18
### Fixed
- Datapoints inserted into non-existent time series, no longer get their identifier hidden in the `failed` attribute
  on the raised `CogniteNotFoundError`. Any `successful` now also gets reported correctly.

## [7.37.1] - 2024-04-17
### Fixed
- Updating data set ID now works as expected for `ThreeDModelUpdate`.

## [7.37.0] - 2024-04-16
### Fixed
- Now handle unknown data types in DM

## [7.36.0] - 2024-04-16
### Fixed
- Now handle unknown filter types in DM
- Add support for the "invalid" filter type in DM

## [7.35.0] - 2024-04-16
### Added
- Datapoints insert methods `insert` and `insert_multiple` now support ingesting (optional) status codes.

## [7.34.0] - 2024-04-11
### Added
- Datapoints method `retrieve_latest` now supports status codes.
- Slicing or indexing a `Datapoints` or `DatapointsArray` instance, now propagates status codes (when present).

## [7.33.1] - 2024-04-10
### Fixed
- Ordering of elements from calls to `retrieve_multiple` now match the requested elements. For SDK versions between
  7.0.0 and 7.33.1, the ordering has been broken when >> 1k elements has been requested (the more requests used, the
  more likely that a chunk was out of order).

## [7.33.0] - 2024-04-08
### Added
- All datapoints retrieve methods (except `retrieve_latest`) now support status codes. Note: Support for *inserting*
  datapoints with status codes will be released shortly. There are three new arguments:
    * `include_status (bool)`: Toggle the return of status code and -symbol on/off, only valid for raw datapoints.
    * `ignore_bad_datapoints (bool)`: For raw datapoints: Whether to return those marked bad (or not).
      For aggregates: Whether the time periods of bad datapoints should affect aggregate calculations (or not).
    * `treat_uncertain_as_bad (bool)`: Toggle whether datapoints marked uncertain should be regarded as good or bad.
- The `to_pandas` method for `Datapoints`, `DatapointsList`, `DatapointsArray` and `DatapointsArrayList` now accepts
  a new parameter, `include_status (bool)`, that controls whether to include status codes & -symbols as separate columns.
- New datapoints query class, `DatapointsQuery`, to make writing custom queries easier, type-safe and more robust,
  as opposed to passing dictionaries (of settings).
### Deprecated
- Passing *custom* datapoints queries using dictionaries is deprecated and will be removed in the next major release.
  Consider refactoring already to `DatapointsQuery`. Example: `{"id": 12, "aggregates" : "min", "granularity": "6h"} ->
  DatapointsQuery(id=12, aggregates="min", granularity="6h")`.

## [7.32.8] - 2024-04-08
### Fixed
- When using TimeSeries objects without `external_id` as part of the `variables` parameter in a synthetic datapoints
  query, a `CogniteNotFoundError` would most likely be raised, due to `None` being silently cast to a string. It now
  raises a friendly `ValueError`.
- An invalid expression could be created when using multiple variables in a synthetic datapoints query. This happened
  while substituting the variables into the expression; this was done one at a time, leading to later replacements
  possibly affecting earlier ones. Now all variables are substituted at the same time/in a single call.
### Improved
- Passing sympy symbols as part of the variables mapping (in synthetic datapoints queries) is now documented properly
  and "officially supported".

## [7.32.7] - 2024-04-05
### Fixed
- Inserting sequence data using `insert_dataframe` would by default drop all rows that contained at least one missing value.
  This has now been fixed to only remove rows where all values are missing.

## [7.32.6] - 2024-04-05
### Fixed
- `AssetsAPI.create_hierarchy` now properly supports `AssetWrite`.

## [7.32.5] - 2024-04-04
### Improved
- Type validation of identifiers

## [7.32.4] - 2024-03-28
### Fixed
- Several methods for `DatapointsArray` that previously failed for string datapoints due to bad handling
  of numpy `dtype`-to-native conversion.

## [7.32.3] - 2024-03-27
### Removed
- Support for `protobuf==3.*` was dropped.

## [7.32.2] - 2024-03-26
### Added
- Missing filterable properties `unit_external_id` and `unit_quantity` to `DatapointSubscriptionProperty`.
  Note: was renamed from `DatapointSubscriptionFilterProperties`, which is now a deprecated alias.

## [7.32.1] - 2024-03-25
### Fixed
- Fix type hints for functions data classes Function/FunctionSchedule/FunctionCall

## [7.32.0] - 2024-03-25
### Changed
- Type hint for `id`, `last_updated_time`, and `create_time` attributes are no longer `Optional` on
  subclasses of `CogniteResource`. This is to reflect that these attributes are always set when the
  object is returned by the SDK.

## [7.31.0] - 2024-03-24
### Added
- Retrieve method for session, `client.iam.session.retrieve`
- The parameter `limit` to the method `client.iam.session.list`.
### Fixed
- The method `client.iam.session.revoke` is now overloaded correctly and returns a `Session` for single id
  and a `SessionList` for multiple ids.

## [7.30.1] - 2024-03-23
### Fixed
- When calling `client.sequences.data.retrieve` in a Jupyter Notebook the returning `SequenceRowsList` no longer raises
  `AttributeError: 'dict' object has no attribute '_repr_html_'` (the HTML representation of `SequenceRowsList` was failing).

## [7.30.0] - 2024-03-20
### Added
- `Properties` class, as used on e.g. `Node` and `Edge`, now renders in Jupyter Notebooks (`_repr_html_` added).

## [7.29.0] - 2024-03-20
### Added
- Direct access to the columns/data stored on raw rows have been added (alongside a `.get` method). Example usage:
  `row["my_col"]` (short-cut for: `row.columns["my_col"]`).

## [7.28.2] - 2024-03-14
### Fixed
- Retrieving more than 100 containers, views, data models, or spaces no longer raises a `CogniteAPIError`.

## [7.28.1] - 2024-03-13
### Fixed
- Fixed issue causing multipart file upload to fail when mime-type was set.

## [7.28.0] - 2024-03-13
### Added
- Added support for advanced filter query in the `list()` (and `__call__()`) method of `assets`, `events`, `sequences`,
  and `time_series` APIs. Now you are able to use advanced filter (like in `filter()`) at the same time as the simple
  filter properties, allowing for more complex requests.
- Added missing `sort` parameter to `list()` and `__call__()` methods for `AssetsAPI`.
- Added missing `sort` parameter to `list()` and `__call__()` methods for `TimeSeriesAPI`.
- Added missing `sort` and `partitions` parameters to `list()` and `__call__()` methods for `SequencesAPI`.
### Deprecated
- Added a deprecation warning on the `filter()` method of `assets`, `events`, `sequences`, and `time_series` APIs as
  its functionality is fully covered by the `list()` method.

## [7.27.2] - 2024-03-08
### Added
- Retry 429s on graphql endpoints

## [7.27.1] - 2024-03-08
### Improved
- When iterating raw rows concurrently, a max queue size for pending results have been added to keep a stable low
  bounded memory usage profile (for when the caller's code isn't processing fast enough to keep up). Worth noting
  that this has no effect on the total retrieval time.

## [7.27.0] - 2024-03-06
### Added
- Added support for multipart file uploads using the `client.files.multipart_upload_session` method.

## [7.26.2] - 2024-03-05
### Fixed
- Fixed a regression from 7.26.1 in the logic for when to refresh token.

## [7.26.1] - 2024-03-05
### Fixed
- The `CredentialProvider` class for client credentials, `OAuthClientCredentials`, was switched from using the non-standard
  field `expires_at` to `expires_in` that's part of the OAuth 2.0 standard (RFC 6749).

## [7.26.0] - 2024-02-29
### Added
- In data modeling, added support for setting floats with units in containers. In addition, added support for retrieving,
  listing, searching, aggregating, querying and syncing nodes/edges with a target unit or target unit system.

## [7.25.0] - 2024-02-29
### Added
- Support for sorting on `client.data_modeling.instances.search`

## [7.24.4] - 2024-02-28
### Fixed
- Unknown ACLs, actions or scopes no longer causes `IAMAPI.[groups.list(...), token.inspect()]` to raise.
### Added
- New action for `DataModelInstancesAcl` added: `Write_Properties`.

## [7.24.3] - 2024-02-28
### Fixed
- Fix handling of GeometryCollection objects in the Documents API.

## [7.24.2] - 2024-02-25
### Fixed
- [Pyodide/WASM only] The list method for raw rows now works for non-finite queries (got broken in `7.24.1`).

## [7.24.1] - 2024-02-25
### Fixed
- [Pyodide/WASM only] The iteration method for raw rows now yields rows _while running_ (instead of waiting for tasks to finish first).

## [7.24.0] - 2024-02-25
### Added
- New parameter for `client.raw.rows(...)`: `partitions`. This enables greater throughput thorough concurrent reads when using
  the generator method (while still keeping a low memory impact). For backwards compatibility, the default is _no concurrency_.
  When specified, can be used together with a finite limit, as opposed to most (if not all) other resources/APIs.
- New parameter for `client.raw.rows.list(...)`: `partitions`. For backwards compatibility, the default is _no concurrency_ when
  a finite `limit` is given, and _"max" concurrency_ (`partitions=max_workers`) otherwise. Partitions can be used with finite limits.
  With this change it is easy to set an appropriate level of concurrency without messing with the global client configuration.
### Changed
- Default configuration setting of `max_workers` has been changed from 10 to 5 (to match the documentation).

## [7.23.1] - 2024-02-23
### Fixed
- Add missing `partition` scope to `seismicAcl`.

## [7.23.0] - 2024-02-23
### Added
- Make properties on instances (`Node`, `Edge`) easier to work with, by implementing support for direct indexing (and a `.get` method).
  If the instances have properties from no source or multiple sources, an error is raised instead. Example usage: `instance["my_prop"]`
  (short-cut for: `instance.properties[ViewId("space", "ext.id", "version")]["my_prop"]`)

## [7.22.0] - 2024-02-21
### Added
- Data point subscriptions reaches General Availability (GA).
  - Use the new [Data point subscriptions](https://developer.cognite.com/dev/concepts/data_point_subscriptions/)
    feature to configure a subscription to listen to changes in one or more time series (in ingestion order).
    The feature is intended to be used where data points consumers need to keep up to date with
    changes to one or more time series without the need to read the entire time series again.
### Changed
- Removed the `ignore_unknown_ids` flag from `client.time_series.subscriptions.retrieve()` to stay consistent with other resource types.

## [7.21.1] - 2024-02-20
### Fixed
- Data Workflows: mark parameter `jobId` as optional in `TransformationTaskOutput`, as it may not be populated in case of a failure.

## [7.21.0] - 2024-02-20
### Added
- Parameter `sort` to `client.documents.list`.

## [7.20.1] - 2024-02-19
### Fixed
- `DMLApplyResult` no longer fails when converted to a string (representation).

## [7.20.0] - 2024-02-13
### Fixed
- internal json encoder now understands CogniteObject and CogniteFilter objects, so that they are
  correctly serialized when used in nested structures.

## [7.19.2] - 2024-02-13
### Fixed
- Addressed `FutureWarning` coming from pandas dependency (granularity to pandas frequency translation of sec/min/hour and 'year start')
- Fixed `granularity` setting in `DatapointsAPI.retrieve_dataframe_in_tz` showing up as number of hours instead of e.g. week or year.

## [7.19.1] - 2024-02-12
### Fixed
- Calls to ... are now retried automatically:
    * Functions API: `list`, `retrieve`, `retrieve_multiple`, `activate`
    * FunctionCalls API: `list`, `retrieve`
    * FunctionSchedules API: `list`, `retrieve`
    * ExtractionPipelines API: `retrieve_multiple`
    * ExtractionPipelineRuns API: `list`
    * Transformations API: `list`, `retrieve`, `retrieve_multiple`, `preview`
    * TransformationJobs API: `retrieve`, `retrieve_multiple`
    * TransformationSchedules API: `retrieve`, `retrieve_multiple`
    * Geospatial API:  `list_feature_types`, `retrieve_feature_types`, `retrieve_features`, `list_features`,
      `search_features`, `stream_features`, `aggregate_features`, `get_coordinate_reference_systems`, `get_raster`, `compute`,
    * UserProfiles API: `retrieve`, `search`
    * Documents API: `search`, `list`, `__call__`, `aggregate_count`, `aggregate_cardinality_values`, `aggregate_cardinality_properties`,
      `aggregate_unique_values`, `aggregate_unique_properties`
    * ThreeDRevisions API: `filter_nodes`

## [7.19.0] - 2024-02-12
### Added
- Helper methods to `View`, `ViewApply`, `ViewList` and `ViewApplyList` `referenced_containers` which returns the
  containers referenced by in the view(s).

## [7.18.0] - 2024-02-08
### Added
- Support for `target_unit` and `target_unit_system` in synthetic time series.

## [7.17.4] - 2024-02-07
### Added
- Allow using container property reference in `NodeResultSetExpression.through` in addition to view property reference

## [7.17.3] - 2024-02-06
### Fixed
- Creating a Cognite Function from a directory with `skip_folder_validation=False` no longer raises `ModuleNotFoundError`
  for Pyodide (WASM) users.

## [7.17.2] - 2024-02-04
### Fixed
- Uploading files now accepts Labels again as part of file metadata. This addresses a bug introduced in v7, which caused
  a `ValueError` to be raised.

## [7.17.1] - 2024-02-02
### Fixed
- An (extreme) edge case where an empty, unnecessary API request for datapoints would be sent leading to a `CogniteAPIError`.
- Certain granularity inputs (when using the `DatapointsAPI`) no longer cause a `ValueError` to be raised with confusing/wrong wording.

## [7.17.0] - 2024-02-01
### Fixed
- Calls to `AnnotationsAPI.[list|retrieve|retrieve_multiple|reverse_lookup]` are now retried automatically.
- Calls to `AnnotationsAPI.reverse_lookup` now also accept the standard values (`-1, inf`) to indicate 'no limit'.
### Improved
- Calls to `AnnotationsAPI.list` with more than 1000 `annotated_resource_ids` are now batched automatically for the user.
  Previously these would raise an API error.

## [7.16.0] - 2024-01-30
### Added
- When listing instances (and when using `search`, `aggregate` and `histogram`), a new `space` parameter has been added;
  you may pass either a single space identifier (or a list of several). Note that this is just for convenience, using
  `filter` still works (and is necessary for more complex queries).
- New convenience filter, `SpaceFilter`, makes filtering on space simpler.

## [7.15.1] - 2024-01-23
### Fixed
- When calling `to_pandas` with `expand_properties=True` on an instance or instance list with no properties, the SDK will
  no longer raise ValueError, but drop the empty properties row/column.

## [7.15.0] - 2024-01-22
### Improved
- Only run pypi version check once, despite instantiating multiple clients. And make it async too.

## [7.14.0] - 2024-01-22
### Changed
- Helper methods to get related resources on `Asset` class now accept `asset_ids` as part of keyword arguments.
### Added
- Helper methods to get related resources on `AssetList` class now accept keyword arguments that are passed on to
  the list endpoint (for server-side filtering).

## [7.13.8] - 2024-01-19
### Fixed
- `FilesAPI.upload` when using `geo_location` (serialize error).

## [7.13.7] - 2024-01-19
### Fixed
- Type hints for all `.update` and `.upsert` methods accept Write classes in addition to Read and Update classes.
- Missing overloading of the `.update` methods on `client.three_d.models.update`, `client.transformations.update`,
  `client.transformations.schedules.update`, `client.relationships.update`, and `client.data_sets.update`.

## [7.13.6] - 2024-01-18
### Added
- Helper method `as_tuple` to `NodeId` and `EdgeId`.

## [7.13.5] - 2024-01-16
### Added
- EdgeConnection, MultiEdgeConnection, MultiReverseDirectRelation and their corresponding Apply View dataclasses are now importable from `cognite.client.dataclasses.data_modeling`.

## [7.13.4] - 2024-01-13
### Fixed
- When calling `WorkflowExecution.load` not having a `schedule` would raise a `KeyError` even though it is optional. This is now fixed.
- When calling `Datapoints.load` not having a `isString` would raise a `KeyError` even though it is optional. This is now fixed.
- Most `CogniteResourceList.as_write()` would raise a `CogniteMissingClientError` when called from a class with missing cognite_client. This is now fixed.

## [7.13.3] - 2024-01-12
### Added
- `View.as_property_ref` and `Container.as_property_ref` to make it easier to create property references
  (used to only be available on `ViewId` and `ContainerId`).

## [7.13.2] - 2024-01-11
### Fixed
- When calling `ExtractionPipeline.load` not having a `schedule` would raise a `KeyError` even though it is optional. This is now fixed.

## [7.13.1] - 2024-01-10
### Improved
- Respect the `isAutoRetryable` flag on error responses from the API when retrying requests.

## [7.13.0] - 2024-01-09
### Changed
- Units on Time Series (including unit conversion) is out of beta and will no longer issue warnings on usage.

## [7.12.0] - 2024-01-09
### Added
- `DatapointsAPI.retrieve_latest` now accepts `target_unit` or `target_unit_system` parameter.
### Fixed
- `DatapointsAPI.retrieve_latest` when given `LatestDatapointQuery`(s) without a setting for `before`, now correctly use
  the (default) `before` setting as specified in the method call.

## [7.11.0] - 2024-01-09
### Added
- All Cognite resources now have write-version. For example, we have `Asset` and `AssetWrite`, `Event` and `EventWrite`, and so on.
  The new write class reflects the required/optional fields in the API, and is now recommended when creating resources. In addition,
  all read classes and list classes now have a convenience method `as_write` that returns the write class with the same data.
  For example, if you have a `assets` of type `AssetList` you can call `assets.as_write()` which will return a `AssetWriteList`,
  and thus removing all server set fields (like `created_time` and `last_updated_time`). This is useful if you want to
  compare a resource from CDF with a local configuration. In addition, this makes it easier to create a new resource
  using an existing resource as a template.
- Missing overloading of the `.create` methods on `client.iam.security_categories.create`, `client.iam.groups.create`,
  `client.labels.create`, `client.three_d.models.create`, `client.three_d.revisions.create`, `client.three_d.asset_mappings.create`,
  `client.transformations.create`, `client.transformations.schedules.create`, and `client.relationships.create`.
### Changed
- The class `DatapointSubscriptionCreate` has been renamed to `DatapointSubscriptionWrite` to be consistent with the other write classes.
  This is not a breaking change, as the old class is still available for backwards compatibility, but will be removed in the next major version.
### Fixed
- The `node.type` was not set when calling `.as_apply()` or `.as_write()` on a `Node` or `NodeList`. This is now fixed.

## [7.10.1] - 2024-01-08
### Added
- Fix retries for `POST /raw/rows`.

## [7.10.0] - 2024-01-08
### Added
- `geospatial.search_features` and `geospatial.stream_features` now accept the `allow_dimensionality_mismatch` parameter.

## [7.9.0] - 2024-01-05
### Added
- You can now enable or disable user profiles for your CDF project with `client.iam.user_profiles.[enable/disable]`.

## [7.8.10] - 2024-01-04
### Changed
- When using `OidcCredentials` to create a transformation, `cdf_project_name` is no longer optional as required
  by the API.

## [7.8.9] - 2024-01-04
### Fixed
- Pyodide-users of the SDK can now create Transformations with non-nonce credentials without a `pyodide.JsException`
  exception being raised.

## [7.8.8] - 2024-01-03
### Added
- Support for `workflows.cancel`.

## [7.8.7] - 2024-01-03
### Fixed
- Added back `InstancesApply` that was removed in 7.8.6.

## [7.8.6] - 2023-12-27
### Improved
- SDK dependency on the `sortedcontainers` package was dropped.

## [7.8.5] - 2023-12-22
### Fixed
- `DirectRelationReference` is now immutable.
- `DirectRelationReference.load` now correctly handles unknown parameters.

## [7.8.4] - 2023-12-22
### Fixed
- Listing annotations now also accepts `None` and `inf` for the `limit` parameter (to return all), matching what
  was already described in the documentation for the endpoint (for the parameter).
- Calling `to_pandas(...)` on an `DiagramDetectItem` no longer raises `KeyError`.

## [7.8.3] - 2023-12-21
### Fixed
- Revert `SingleHopConnectionDefinition` from a string to child class of `ViewProperty`.
- If a `ViewProperty` or `ViewPropertyApply` dumped before version `7.6` was dumped and loaded after `7.6`, the
  user got a `KeyError: 'container'`. The `load` methods are now backwards compatible with the old format.

## [7.8.2] - 2023-12-21
### Fixed
- Revert `SingleHopConnectionDefinitionApply` from a string to child class of `ViewPropertyApply`.

## [7.8.1] - 2023-12-21
### Fixed
- Calling `to_pandas` with `expand_aggregates=True` on an Asset with aggregated properties would yield a pandas DataFrame
  with the column name `0` instead of `"value"`.
### Improved
- Specification of aggregated properties to `AssetsAPI.[list,filter,__call__]`.

## [7.8.0] - 2023-12-21
### Added
- Instance classes `Node`, `Edge`, `NodeList` and `EdgeList` now supports a new flag `expand_properties` in their `to_pandas` method,
  that makes it much simpler to work with the fetched properties. Additionally, `remove_property_prefix` allows easy prefix
  removal (of the view ID, e.g. `space.external_id/version.my_prop` -> `my_prop`).

## [7.7.1] - 2023-12-20
### Fixed
- Missing legacy capability ACLs: `modelHostingAcl` and `genericsAcl`.
- The `IAMAPI.compare_capabilities` fails with a `AttributeError: 'UnknownAcl' object has no attribute '_capability_name'`
  if the user has an unknwon ACL. This is now fixed by skipping comparison of unknown ACLs and issuing a warning.

## [7.7.0] - 2023-12-20
### Added
- Support for `ViewProperty` types `SingleReverseDirectRelation` and `MultiReverseDirectRelation` in data modeling.

## [7.6.0] - 2023-12-13
### Added
- Support for querying data models through graphql. See `client.data_modeling.graphql.query`.

## [7.5.7] - 2023-12-12
### Fixed
- Certain combinations of `start`/`end` and `granularity` would cause `retrieve_dataframe_in_tz` to raise due to
  a bug in the calender-arithmetic (`MonthAligner`).

## [7.5.6] - 2023-12-11
### Added
- Missing legacy scopes for `Capability`: `LegacySpaceScope` and `LegacyDataModelScope`.

## [7.5.5] - 2023-12-11
### Added
- Added `poll_timeout` parameter on `time_series.subscriptions.iterate_data`. Will keep the connection open and waiting,
  until new data is available, up to `poll_timeout` seconds.

## [7.5.4] - 2023-12-06
### Changed
- The `partitions` parameter is no longer respected when using generator methods to list resources
- The `max_workers` config option has been moved from ClientConfig to the global config.

## [7.5.3] - 2023-12-06
### Added
- Support for `subworkflow` tasks in `workflows`.

## [7.5.2] - 2023-12-05
### Fixed
- The built-in `hash` function was mistakenly stored on `WorkflowDefinitionUpsert` instances after `__init__` and has been removed.

## [7.5.1] - 2023-12-01
### Changed
- Raise an exception if `ClientConfig:base_url` is set to `None` or an empty string

## [7.5.0] - 2023-11-30
### Added
- `chain_to` to `NodeResultSetExpression` and `NodeResultSetExpression`, and `direction` to `NodeResultSetExpression`.

## [7.4.2] - 2023-11-28
### Improved
- Quality of life improvement to `client.extraction_pipelines.runs.list` method. The `statuses` parameter now accepts
  a single value and the annotation is improved. The parameter `created_time` can now be given on the format `12d-ago`.

## [7.4.1] - 2023-11-28
### Fixed
- Error in validation logic when creating a `Transformation` caused many calls to `client.transformations.update` to fail.

## [7.4.0] - 2023-11-27
### Changed
- Unit Catalog API is out of beta and will no longer issue warnings on usage. Access is unchanged: `client.units`.

## [7.3.3] - 2023-11-22
### Fixed
- Added action `Delete` in `ProjectsAcl`.

## [7.3.2] - 2023-11-21
### Fixed
- `workflows.retrieve` and `workflows.versions.retrieve` returned None if the provided workflow external id contained special characters. This is now fixed.

## [7.3.1] - 2023-11-21
### Fixed
- Replaced action `Write` with `Create` in `ProjectsAcl`, as `Write` is not a valid action and `Create` is the correct one.

## [7.3.0] - 2023-11-20
### Added
- Added Scope `DataSet` for `TimeSeriesSubscriptionsAcl`.
- Added `data_set_id` to `DatapointSubscription`.

## [7.2.1] - 2023-11-17
### Fixed
- The new compare methods for capabilities in major version 7, `IAMAPI.verify_capabilities` and `IAMAPI.compare_capabilities`
  now works correctly for rawAcl with database scope ("all tables").
### Removed
- Capability scopes no longer have the `is_within` method, and capabilities no longer have `has_capability`. Use the more
  general `IAMAPI.compare_capabilities` instead.

## [7.2.0] - 2023-11-16
### Added
- The `trigger` method of the Workflow Execution API, now accepts a `client_credentials` to allow specifying specific
  credentials to run with. Previously, the current credentials set on the CogniteClient object doing the call would be used.

## [7.1.0] - 2023-11-16
### Added
- The list method for asset mappings in the 3D API now supports `intersects_bounding_box`, allowing users to only
  return asset mappings for assets whose bounding box intersects with the given bounding box.

## [7.0.3] - 2023-11-15
### Fixed
- Bug when `cognite.client.data_classes.filter` used with any `data_modeling` endpoint raised a `CogniteAPIError` for
  snake_cased properties. This is now fixed.
- When calling `client.relationships.retrieve`, `.retrieve_multiple`, or `.list` with `fetch_resources=True`, the
  `target` and `source` resources were not instantiated with a `cognite_client`. This is now fixed.

## [7.0.2] - 2023-11-15
### Fixed
- Missing Scope `DataSet` for `TemplateGroupAcl` and `TemplateInstancesAcl`.

## [7.0.1] - 2023-11-14
### Fixed
- Data modeling APIs now work in WASM-like environments missing the threading module.

## [7.0.0] - 2023-11-14
This release ensure that all CogniteResources have `.dump` and `.load` methods, and that calling these two methods
in sequence produces an equal object to the original, for example,
`my_asset == Asset.load(my_asset.dump(camel_case=True)`. In addition, this ensures that the output of all `.dump`
methods are `json` and `yaml` serializable. Additionally, the default for `camel_case` has been changed to `True`.

### Improved
- Read operations, like `retrieve_multiple` will now fast-fail. Previously, all requests would be executed
  before the error was raised, potentially fetching thousands of unneccesary resources.

### Added
- `CogniteResource.to_pandas` and `CogniteResourceList.to_pandas` now converts known timestamps to `datetime` by
  default. Can be turned off with the new parameter `convert_timestamps`. Note: To comply with older pandas v1, the
  dtype will always be `datetime64[ns]`, although in v2 this could have been `datetime64[ms]`.
- `CogniteImportError` can now be caught as `ImportError`.

### Deprecated
- The Templates API (migrate to Data Modeling).
- The `client.assets.aggregate` use `client.assets.aggregate_count` instead.
- The `client.events.aggregate` use `client.events.aggregate_count` instead.
- The `client.sequence.aggregate` use `client.sequence.aggregate_count` instead.
- The `client.time_series.aggregate` use `client.time_series.aggregate_count` instead.
- In `Transformations` attributes `has_source_oidc_credentials` and `has_destination_oidc_credentials` are deprecated,
  and replaced by properties with the same names.

### Changed
- All `.dump` methods now uses `camel_case=True` by default. This is to match the intended use case, preparing the
  object to be sent in an API request.
- `CogniteResource.to_pandas` now more closely resembles `CogniteResourceList.to_pandas` with parameters
`expand_metadata` and `metadata_prefix`, instead of accepting a sequence of column names (`expand`) to expand,
with no easy way to add a prefix. Also, it no longer expands metadata by default.
- Additionally, `Asset.to_pandas`, now accepts the parameters `expand_aggregates` and `aggregates_prefix`. Since
  the possible `aggregates` keys are known, `camel_case` will also apply to these (if expanded) as opposed to
  the metadata keys.
- More narrow exception types like `CogniteNotFoundError` and `CogniteDuplicatedError` are now raised instead of
  `CogniteAPIError` for the following methods: `DatapointsAPI.retrieve_latest`, `RawRowsAPI.list`,
  `RelationshipsAPI.list`, `SequencesDataAPI.retrieve`, `SyntheticDatapointsAPI.query`. Additionally, all calls
  using `partitions` to API methods like `list` (or the generator version) now do the same.
- The `CogniteResource._load` has been made public, i.e., it is now `CogniteResource.load`.
- The `CogniteResourceList._load` has been made public, i.e., it is now `CogniteResourceList.load`.
- All `.delete` and `.retrieve_multiple` methods now accepts an empty sequence, and will return an empty `CogniteResourceList`.
- All `assert`s meant for the SDK user, now raise appropriate errors instead (`ValueError`, `RuntimeError`...).
- `CogniteAssetHierarchyError` is no longer possible to catch as an `AssertionError`.
- Several methods in the data modelling APIs have had parameter names now correctly reflect whether they accept
  a single or multiple items (i.e. id -> ids).
- `client.data_modeling.instances.aggregate` returns `AggregatedNumberedValue | list[AggregatedNumberedValue] | InstanceAggregationResultList` depending
  on the `aggregates` and `group_by` parameters. Previously, it always returned `InstanceAggregationResultList`.
- The `Group` attribute `capabilities` is now a `Capabilities` object, instead of a `dict`.
- Support for `YAML` in all `CogniteResource.load()` and `CogniteResourceList.load()` methods.
- The `client.sequences.data` methods `.retrieve`, `.retrieve_last_row` (previously `retrieve_latest`), `.insert`  method has changed signature:
  The parameter `column_external_ids` is renamed `columns`. The old parameter `column_external_ids` is still there, but is
  deprecated. In addition, int the `.retrieve` method, the parameters `id` and `external_id` have
  been moved to the beginning of the signature. This is to better match the API and have a consistent overload
  implementation.
- The class `SequenceData` has been replaced by `SequenceRows`. The old `SequenceData` class is still available for
  backwards compatibility, but will be removed in the next major version. However, all API methods now return
  `SequenceRows` instead of `SequenceData`.
- The attribute `columns` in `Sequence` has been changed from `typing.Sequence[dict]` to `SequnceColumnList`.
- The class `SequenceRows` in `client.data_classes.transformations.common` has been renamed to `SequenceRowsDestination`.
- The `client.sequences.data.retrieve_latest` is renamed `client.sequences.data.retrieve_last_row`.
- Classes `Geometry`, `AssetAggregate`, `AggregateResultItem`, `EndTimeFilter`, `Label`, `LabelFilter`, `ExtractionPipelineContact`,
  `TimestampRange`, `AggregateResult`, `GeometryFilter`, `GeoLocation`, `RevisionCameraProperties`, `BoundingBox3D` are no longer
  `dict` but classes with attributes matching the API.
- Calling `client.iam.token.inspect()` now gives an object `TokenInspection` with attribute `capabilities` of type `ProjectCapabilityList`
  instead of `list[dict]`
- In data class `Transformation` the attribute `schedule`, `running_job`, and `last_running_job`, `external_id` and `id`
  are set to the `Transformation` `id` and `external_id` if not set. If they are set to a different value, a `ValueError` is raised

### Added
- Added `load` implementation for `VisionResource`s: `ObjectDetection`, `TextRegion`, `AssetLink`, `BoundingBox`,
  `CdfRerourceRef`, `Polygon`, `Polyline`, `VisionExtractPredictions`, `FeatureParameters`.
- Missing `dump` and `load` methods for `ClientCredentials`.
- Literal annotation for `source_type` and `target_type` in `Relationship`
- In transformations, `NonceCredentials` was missing `load` method.
- In transformations, `TransformationBlockedInfo` was missing `.dump` method
- `capabilities` in `cognite.client.data_classes` with data classes for all CDF capabilities.
- All `CogniteResource` and `CogniteResourcelist` objects have `.dump_yaml` methods, for example, `my_asset_list.dump_yaml()`.

### Removed
- Deprecated methods `aggregate_metadata_keys` and `aggregate_metadata_values` on AssetsAPI.
- Deprecated method `update_feature_types` on GeospatialAPI.
- Parameters `property` and `aggregates` for method `aggregate_unique_values` on GeospatialAPI.
- Parameter `fields` for method `aggregate_unique_values` on EventsAPI.
- Parameter `function_external_id` for method `create` on FunctionSchedulesAPI (function_id has been required
  since the deprecation of API keys).
- The `SequenceColumns` no longer set the `external_id` to `column{no}` if it is missing. It now must be set
  explicitly by the user.
- Dataclasses `ViewDirectRelation` and `ContainerDirectRelation` are replaced by `DirectRelation`.
- Dataclasses `MappedPropertyDefinition` and `MappedApplyPropertyDefinition` are replaced by `MappedProperty` and `MappedPropertyApply`.
- Dataclasses `RequiresConstraintDefinition` and `UniquenessConstraintDefinition` are replaced by `RequiresConstraint` and `UniquenessConstraint`.
- In data class `Transformation` attributes `has_source_oidc_credentials` and `has_destination_oidc_credentials` are replaced by properties.

### Fixed
- Passing `limit=0` no longer returns `DEFAULT_LIMIT_READ` (25) resources, but raises a `ValueError`.
- `Asset.dump()` was not dumping attributes `geo_location` and `aggregates` to `json` serializable data structures.
- In data modeling, `NodeOrEdgeData.load` method was not loading the `source` attribute to `ContainerId` or `ViewId`. This is now fixed.
- In data modeling, the attribute `property` used in `Node` and `Edge` was not `yaml` serializable.
- In `DatapointsArray`, `load` method was not compatible with `.dump` method.
- In extraction pipelines, `ExtractionPipelineContact.dump` was not `yaml` serializable
- `ExtractionPipeline.dump` attribute `contacts` was not `json` serializable.
- `FileMetadata.dump` attributes `labels` and `geo_location` was not `json` serializable.
- In filtering, filter `ContainsAll` was missing in `Filter.load` method.
- Annotation for `cpu` and `memory` in `Function`.
- `GeospatialComputedResponse.dump` attribute `items` was not `yaml` serializable
- `Relationship.dump` was not `json` serializable.
- `Geometry.dump` was not `json` serializable.
- In templates, `GraphQlResponse.dump` was not `json` serializable, and `GraphQlResponse.dump` failed to load
  `errors` `GraphQlError`.
- `ThreeDModelRevision` attribute `camera` was not dumped as `yaml` serializable and
  not loaded as `RevisionCameraProperties`.
- `ThreeDNode` attribute `bounding_box` was not dumped as `yaml` serializable and
  not loaded as `BoundingBox3D`.
- `Transformation` attributes `source_nonce`, `source_oidc_credential`, `destination_nonce`,
  and `destination_oidc_credentials` were not dumped as `json` serializable and `loaded` with
  the appropriate data structure. In addition, `TransformationBlockedInfo` and `TransformationJob`
  were not dumped as `json` serializable.
- `TransformationPreviewResult` was not dumping attribute `schema` as `yaml` serializable, and the
  `load` and `dump` methods were not compatible.
- In transformations, `TransformationJob.dump` was not `json` serializable, and attributes
  `destination` and `status` were not loaded into appropriate data structures.
- In transformations, `TransformationSchemaMapType.dump` was not `json` serializable.
- In `annotation_types_images`, implemented `.load` for `KeypointCollection` and `KeypointCollectionWithObjectDetection`.
- Bug when dumping `documents.SourceFile.dump(camel_case=True)`.
- Bug in `WorkflowExecution.dump`
- Bug in `PropertyType.load`

## [6.39.6] - 2023-11-13
## Fixed
- HTTP status code retry strategy for RAW and labels. `/rows/insert` and `/rows/delete` will now
  be retried for all status codes in `config.status_forcelist` (default 429, 502, 503, 504), while
  `/dbs/{db}` and `/tables/{table}` will now only be retried for 429s and connection errors as those
  endpoints are not idempotent.
- Also, `labels/list` will now also be retried.

## [6.39.5] - 2023-11-12
## Fixed
- The `.apply()` methods of `MappedProperty` now has the missing property `source`.

## [6.39.4] - 2023-11-09
## Fixed
- Fetching datapoints from dense time series using a `targetUnit` or a target `targetUnitSystem` could result
  in some batches not being converted to the new unit.

## [6.39.3] - 2023-11-08
## Fixed
- The newly introduced parameter `connectionType` was assumed to be required from the API. This is not the case.

## [6.39.2] - 2023-11-08
## Fixed
- When listing `client.data_modeling.views` the SDK raises a `TypeError`. This is now fixed.

## [6.39.1] - 2023-11-01
## Fixed
- When creating transformations using backup auth. flow (aka a session could not be created for any reason),
  the scopes for the credentials would not be passed correctly (bug introduced in 6.25.1).

## [6.39.0] - 2023-11-01
## Added
- Support for `concurrencyPolicy` property in Workflows `TransformationsWorker`.

## [6.38.1] - 2023-10-31
### Fixed
- `onFailure` property in Workflows was expected as mandatory and was raising KeyError if it was not returned by the API.
  The SDK now assumes the field to be optional and loads it as None instead of raising an error.

## [6.38.0] - 2023-10-30
### Added
- Support `onFailure` property in Workflows, allowing marking Tasks as optional in a Workflow.

## [6.37.0] - 2023-10-27
### Added
- Support for `type` property in `NodeApply` and `Node`.

## [6.36.0] - 2023-10-25
### Added
- Support for listing members of Data Point Subscription, `client.time_series.subscriptions.list_member_time_series()`. Note this is an experimental feature.

## [6.35.0] - 2023-10-25
### Added
- Support for `through` on node result set expressions.

### Fixed
- `unit` on properties in data modeling. This was typed as a string, but it is in fact a direct relation.

## [6.34.2] - 2023-10-23
### Fixed
- Loading a `ContainerApply` from source failed with `KeyError` if `nullable`, `autoIncrement`, or `cursorable` were not set
  in the `ContainerProperty` and `BTreeIndex` classes even though they are optional. This is now fixed.

## [6.34.1] - 2023-10-23
### Added
- Support for setting `data_set_id` and `metadata` in `ThreeDModelsAPI.create`.
- Support for updating `data_set_id` in `ThreeDModelsAPI.update`.

## [6.34.0] - 2023-10-20
### Fixed
- `PropertyType`s no longer fail on instantiation, but warn on missing SDK support for the new property(-ies).

### Added
- `PropertyType`s `Float32`, `Float64`, `Int32`, `Int64` now support `unit`.

## [6.33.3] - 2023-10-18
### Added
- `functions.create()` now accepts a `data_set_id` parameter. Note: This is not for the Cognite function, but for the zipfile containing
  the source code files that is uploaded on the user's behalf (from which the function is then created). Specifying a data set may
  help resolve the error 'Resource not found' (403) that happens when a user is not allowed to create files outside a data set.

## [6.33.2] - 2023-10-16
### Fixed
- When fetching datapoints from "a few time series" (implementation detail), all missing, non-ignorable time series
  are now raised together in a `CogniteNotFoundError` rather than only the first encountered.

### Improved
- Datapoints fetching has a lower peak memory consumption when fetching from multiple time series simultaneously.

## [6.33.1] - 2023-10-14
### Fixed
- `Function.list_schedules()` would return schedules unrelated to the function if the function did not have an external id.

## [6.33.0] - 2023-10-13
### Added
- Support for providing `DirectRelationReference` and `NodeId` as direct relation values when
ingesting node and edge data.

## [6.32.4] - 2023-10-12
### Fixed
- Filters using e.g. metadata keys no longer dumps the key in camel case.

## [6.32.3] - 2023-10-12
### Added
- Ability to toggle the SDK debug logging on/off by setting `config.debug` property on a CogniteClient to True (enable) or False (disable).

## [6.32.2] - 2023-10-10
### Added
- The credentials class used in TransformationsAPI, `OidcCredentials`, now also accepts `scopes` as a list of strings
  (used to be comma separated string only).

## [6.32.1] - 2023-10-10
### Added
- Missing `unit_external_id` and `unit_quantity` fields on `TimeSeriesProperty`.

## [6.32.0] - 2023-10-09
### Fixed
- Ref to openapi doc in Vision extract docstring
- Parameters to Vision models can be given as Python dict (updated doc accordingly).
- Don't throw exception when trying to save empty list of vision extract predictions as annotations. This is to avoid having to wrap this method in try-except for every invocation of the method.

### Added
- Support for new computer vision models in Vision extract service: digital gauge reader, dial gauge reader, level gauge reader and valve state detection.

## [6.31.0] - 2023-10-09
### Added
Support for setting and fetching TimeSeries and Datapoints with "real" units (`unit_external_id`).
- TimeSeries has a new field `unit_external_id`, which can be set when creating or updating it. This ID must refer to a
  valid unit in the UnitCatalog, see `client.units.list` for reference.
- If the `unit_external_id` is set for a TimeSeries, then you may retrieve datapoints from that time series in any compatible
  units. You do this by specifying the `target_unit` (or `target_unit_system`) in a call to any of the datapoints `retrieve`
  methods, `retrieve`, `retrieve_arrays`, `retrieve_dataframe`, or `retrieve_dataframe_in_tz`.

## [6.30.2] - 2023-10-09
### Fixed
- Serialization of `Transformation` or `TransformationList` no longer fails in `json.dumps` due to unhandled composite objects.

## [6.30.1] - 2023-10-06
### Added
- Support for metadata on Workflow executions. Set custom metadata when triggering a workflow (`workflows.executions.trigger()`). The metadata is included in results from `workflows.executions.list()` and `workflows.executions.retrieve_detailed()`.

## [6.30.0] - 2023-10-06
### Added
- Support for the UnitCatalog with the implementation `client.units`.

## [6.29.2] - 2023-10-04
### Fixed
- Calling some of the methods `assets.filter()`, `events.filter()`, `sequences.filter()`, `time_series.filter()` without a `sort` parameter could cause a `CogniteAPIError` with a 400 code. This is now fixed.

## [6.29.1] - 2023-10-04
### Added
- Convenience method `to_text` on the `FunctionCallLog` class which simplifies printing out function call logs.

## [6.29.0] - 2023-10-04
### Added
- Added parameter `resolve_duplicate_file_names` to `client.files.download`.
  This will keep all the files when downloading to local machine, even if they have the same name.

## [6.28.5] - 2023-10-03
### Fixed
- Bugfix for serialization of Workflows' `DynamicTasksParameters` during `workflows.versions.upsert` and `workflows.execution.retrieve_detailed`

## [6.28.4] - 2023-10-03
### Fixed
- Overload data_set/create for improved type safety

## [6.28.3] - 2023-10-03
### Fixed
- When uploading files as strings using `client.files.upload_bytes` the wrong encoding is used on Windows, which is causing
  part of the content to be lost when uploading. This is now fixed.

## [6.28.2] - 2023-10-02
### Fixed
- When cache lookup did not yield a token for `CredentialProvider`s like `OAuthDeviceCode` or `OAuthInteractive`, a
  `TypeError` could be raised instead of initiating their authentication flow.

## [6.28.1] - 2023-09-30
### Improved
- Warning when using alpha/beta features.

## [6.28.0] - 2023-09-26
### Added
- Support for the WorkflowOrchestrationAPI with the implementation `client.workflows`.

## [6.27.0] - 2023-09-24
### Changed
- Reduce concurrency in data modeling client to 1

## [6.26.0] - 2023-09-22
### Added
- Support `partition` and `cursor` parameters on `time_series.subscriptions.iterate_data`
- Include the `cursor` attribute on `DatapointSubscriptionBatch`, which is yielded in every iteration
of `time_series.subscriptions.iterate_data`.

## [6.25.3] - 2023-09-19
### Added
- Support for setting and retrieving `data_set_id` in data class `client.data_classes.ThreeDModel`.

## [6.25.2] - 2023-09-17
### Fixed
- Using the `HasData` filter would raise an API error in CDF.

## [6.25.1] - 2023-09-15
### Fixed
- Using nonce credentials now works as expected for `transformations.[create, update]`. Previously, the attempt to create
  a session would always fail, leading to nonce credentials never being used (full credentials were passed to- and
  stored in the transformations backend service).
- Additionally, the automatic creation of a session no longer fails silently when an `CogniteAuthError` is encountered
  (which happens when the credentials are invalid).
- While processing source- and destination credentials in `client.transformations.[create, update]`, an `AttributeError`
  can no longer be raised (by not specifying project).
### Added
- `TransformationList` now correctly inherits the two (missing) helper methods `as_ids()` and `as_external_ids()`.

## [6.25.0] - 2023-09-14
### Added
- Support for `ignore_unknown_ids` in `client.functions.retrieve_multiple` method.

## [6.24.1] - 2023-09-13
### Fixed
- Bugfix for `AssetsAPI.create_hierarchy` when running in upsert mode: It could skip certain updates above
  the single-request create limit (currently 1000 assets).

## [6.24.0] - 2023-09-12
### Fixed
- Bugfix for `FilesAPI.upload` and `FilesAPI.upload_bytes` not raising an error on file contents upload failure. Now `CogniteFileUploadError` is raised based on upload response.

## [6.23.0] - 2023-09-08
### Added
- Supporting for deleting constraints and indexes on containers.

### Changed
- The abstract class `Index` can no longer be instantiated. Use BTreeIndex or InvertedIndex instead.

## [6.22.0] - 2023-09-08
### Added
- `client.data_modeling.instances.subscribe` which lets you subscribe to a given
data modeling query and receive updates through a provided callback.
- Example on how to use the subscribe method to sync nodes to a local sqlite db.

## [6.21.1] - 2023-09-07
### Fixed
- Concurrent usage of the `CogniteClient` could result in API calls being made with the wrong value for `api_subversion`.

## [6.21.0] - 2023-09-06
### Added
- Supporting pattern mode and extra configuration for diagram detect in beta.

## [6.20.0] - 2023-09-05
### Fixed
- When creating functions with `client.functions.create` using the `folder` argument, a trial-import is executed as part of
  the verification process. This could leave leftover modules still in scope, possibly affecting subsequent calls. This is
  now done in a separate process to guarantee it has no side-effects on the main process.
- For pyodide/WASM users, a backup implementation is used, with an improved cleanup procedure.

### Added
- The import-check in `client.functions.create` (when `folder` is used) can now be disabled by passing
  `skip_folder_validation=True`. Basic validation is still done, now additionally by parsing the AST.

## [6.19.0] - 2023-09-04
## Added
- Now possible to retrieve and update translation and scale of 3D model revisions.

## [6.18.0] - 2023-09-04
### Added
- Added parameter `keep_directory_structure` to `client.files.download` to allow downloading files to a folder structure matching the one in CDF.

### Improved
- Using `client.files.download` will still skip files with the same name when writing to disk, but now a `UserWarning` is raised, specifying which files are affected.

## [6.17.0] - 2023-09-01
### Added
- Support for the UserProfilesAPI with the implementation `client.iam.user_profiles`.

## [6.16.0] - 2023-09-01
### Added
- Support for `ignore_unknown_ids` in `client.relationships.retrieve_multiple` method.

## [6.15.3] - 2023-08-30
### Fixed
- Uploading files using `client.files.upload` now works when running with `pyodide`.

## [6.15.2] - 2023-08-29
### Improved
- Improved error message for `CogniteMissingClientError`. Now includes the type of object missing the `CogniteClient` reference.

## [6.15.1] - 2023-08-29
### Fixed
- Bugfix for `InstanceSort._load` that always raised `TypeError` (now public, `.load`). Also, indirect fix for `Select.load` for non-empty `sort`.

## [6.15.0] - 2023-08-23
### Added
- Support for the DocumentsAPI with the implementation `client.documents`.
- Support for advanced filtering for `Events`, `TimeSeries`, `Assets` and `Sequences`. This is available through the
  `.filter()` method, for example, `client.events.filter`.
- Extended aggregation support for `Events`, `TimeSeries`, `Assets` and `Sequences`. This is available through the five
  methods `.aggregate_count(...)`, `aggregate_cardinality_values(...)`, `aggregate_cardinality_properties(...)`,
  `.aggregate_unique_values(...)`, and `.aggregate_unique_properties(...)`. For example,
  `client.assets.aggregate_count(...)`.
- Added helper methods `as_external_ids` and `as_ids` for `EventList`, `TimeSeriesList`, `AssetList`, `SequenceList`,
  `FileMetaDataList`, `FunctionList`, `ExtractionPipelineList`, and `DataSetList`.

### Deprecated
- Added `DeprecationWarning` to methods `client.assets.aggregate_metadata_keys` and
  `client.assets.aggregate_metadata_values`. The use parameter the `fields` in
  `client.events.aggregate_unique_values` will also lead to a deprecation warning. The reason is that the endpoints
  these methods are using have been deprecated in the CDF API.

## [6.14.2] - 2023-08-22
### Fixed
- All data modeling endpoints will now be retried. This was not the case for POST endpoints.

## [6.14.1] - 2023-08-19
### Fixed
- Passing `sources` as a tuple no longer raises `ValueError` in `InstancesAPI.retrieve`.

## [6.14.0] - 2023-08-14
### Changed
- Don't terminate client.time_series.subscriptions.iterate_data() when `has_next=false` as more data
may be returned in the future. Instead we return the `has_next` field in the batch, and let the user
decide whether to terminate iteration. This is a breaking change, but this particular API is still
in beta and thus we reserve the right to break it without bumping the major version.

## [6.13.3] - 2023-08-14
### Fixed
- Fixed bug in `ViewApply.properties` had type hint `ConnectionDefinition` instead of `ConnectionDefinitionApply`.
- Fixed bug in `dump` methods of `ViewApply.properties` causing the return code `400` with message
  `Request had 1 constraint violations. Please fix the request and try again. [type must not be null]` to be returned
  from the CDF API.

## [6.13.2] - 2023-08-11
### Fixed
- Fixed bug in `Index.load` that would raise `TypeError` when trying to load `indexes`, when an unexpected field was
  encountered (e.g. during a call to `client.data_modeling.container.list`).

## [6.13.1] - 2023-08-09
### Fixed
- Fixed bug when calling a `retrieve`, `list`, or `create` in `client.data_modeling.container` raised a `TypeError`.
  This is caused by additions of fields to the API, this is now fixed by ignoring unknown fields.

## [6.13.0] - 2023-08-07
### Fixed
- Fixed a bug raising a `KeyError` when calling `client.data_modeling.graphql.apply_dml` with an invalid `DataModelingId`.
- Fixed a bug raising `AttributeError` in `SpaceList.to_space_apply_list`, `DataModelList.to_data_model_apply_list`,
  `ViewList.to_view_apply`. These methods have also been renamed to `.as_apply` for consistency
  with the other data modeling resources.

### Removed
- The method `.as_apply` from `ContainerApplyList` as this method should be on the `ContainerList` instead.

### Added
- Missing `as_ids()` for `DataModelApplyList`, `ContainerList`, `ContainerApplyList`, `SpaceApplyList`, `SpaceList`,
  `ViewApplyList`, `ViewList`.
- Added helper method `.as_id` to `DMLApplyResult`.
- Added helper method `.latest_version` to `DataModelList`.
- Added helper method `.as_apply` to `ContainerList`.
- Added container classes `NodeApplyList`, `EdgeApplyList`, and `InstancesApply`.

## [6.12.2] - 2023-08-04
### Fixed
- Certain errors that were previously silently ignored in calls to `client.data_modeling.graphql.apply_dml` are now properly raised (used to fail as the API error was passed nested inside the API response).

## [6.12.1] - 2023-08-03
### Fixed
- Changed the structure of the GraphQL query used when updating DML models through `client.data_modeling.graphql.apply_dml` to properly handle (i.e. escape) all valid symbols/characters.

## [6.12.0] - 2023-07-26
### Added
- Added option `expand_metadata` to `.to_pandas()` method for list resource types which converts the metadata (if any) into separate columns in the returned dataframe. Also added `metadata_prefix` to control the naming of these columns (default is "metadata.").

## [6.11.1] - 2023-07-19
### Changed
- Return type `SubscriptionTimeSeriesUpdate` in `client.time_series.subscriptions.iterate_data` is now required and not optional.

## [6.11.0] - 2023-07-19
### Added
- Support for Data Point Subscription, `client.time_series.subscriptions`. Note this is an experimental feature.


## [6.10.0] - 2023-07-19
### Added
- Upsert method for `assets`, `events`, `timeseries`, `sequences`, and `relationships`.
- Added `ignore_unknown_ids` flag to `client.sequences.delete`

## [6.9.0] - 2023-07-19
### Added
- Basic runtime validation of ClientConfig.project

## [6.8.7] - 2023-07-18
### Fixed
- Dumping of `Relationship` with `labels` is not `yaml` serializable. This is now fixed.

## [6.8.6] - 2023-07-18
### Fixed
- Include `version` in __repr__ for View and DataModel

## [6.8.5] - 2023-07-18
### Fixed
- Change all implicit Optional types to explicit Optional types.

## [6.8.4] - 2023-07-12
### Fixed
- `max_worker` limit match backend for `client.data_modeling`.

## [6.8.3] - 2023-07-12
### Fixed
- `last_updated_time` and `created_time` are no longer optional on InstanceApplyResult

## [6.8.2] - 2023-07-12
### Fixed
- The `.dump()` method for `InstanceAggregationResult` caused an `AttributeError` when called.

## [6.8.1] - 2023-07-08
### Changed
- The `AssetHierarchy` class would consider assets linking their parent by ID only as orphans, contradicting the
  docstring stating "All assets linking a parent by ID are assumed valid". This is now true (they are no longer
  considered orphans).

## [6.8.0] - 2023-07-07
### Added
- Support for annotations reverse lookup.

## [6.7.1] - 2023-07-07
### Fixed
- Needless function "as_id" on View as it was already inherited
### Added
- Flag "all_versions" on data_modeling.data_models.retrieve() to retrieve all versions of a data model or only the latest one
- Extra documentation on how to delete edges and nodes.
- Support for using full Node and Edge objects when deleting instances.

## [6.7.0] - 2023-07-07
### Added
- Support for applying graphql dml using `client.data_modeling.graphql.apply_dml()`.

## [6.6.1] - 2023-07-07
### Improved
- Added convenience function to instantiate a `CogniteClient.default(...)` to save the users from typing the
  default URLs.

## [6.6.0] - 2023-07-06
### Fixed
- Support for query and sync endpoints across instances in the Data Modeling API with the implementation
  `client.data_modeling.instances`, the methods `query` and `sync`.

## [6.5.8] - 2023-06-30
### Fixed
- Serialization of `DataModel`. The bug caused `DataModel.load(data_model.dump(camel_case=True))` to fail with
  a `TypeError`. This is now fixed.

## [6.5.7] - 2023-06-29
### Fixed
- A bug caused by use of snake case in field types causing `NodeApply.dump(camel_case=True)`
  trigger a 400 response from the API.

## [6.5.6] - 2023-06-29
### Fixed
- A bug causing `ClientConfig(debug=True)` to raise an AttributeError

## [6.5.5] - 2023-06-28
### Fixed
- A bug where we would raise the wrong exception when errors on occurred on `data_modeling.spaces.delete`
- A bug causing inconsistent MRO in DataModelList

## [6.5.4] - 2023-06-28
### Added
- Missing query parameters:
     * `inline_views` in `data_modeling.data_models.retrieve()`.
     * `include_global` in `data_modeling.spaces.list()`.
     * `include_inherited_properties` in `data_modeling.views.retrieve()`.

## [6.5.3] - 2023-06-28
### Fixed
- Only validate `space` and `external_id` for `data_modeling` write classes.


## [6.5.2] - 2023-06-27
### Fixed
- Added missing `metadata` attribute to `iam.Group`

## [6.5.1] - 2023-06-27
### Fixed
- Fix typehints on `data_modeling.instances.aggregate()` to not allow Histogram aggregate.
- Moved `ViewDirectRelation.source` property to `MappedProperty.source` where it belongs.

## [6.5.0] - 2023-06-27
### Added
- Support for searching and aggregating across instances in the Data Modeling API with the implementation
  `client.data_modeling.instances`, the methods `search`, `histogram` and `aggregate`.

## [6.4.8] - 2023-06-23
### Fixed
- Handling non 200 responses in `data_modeling.spaces.apply`, `data_modeling.data_models.apply`,
  `data_modeling.views.apply` and `data_modeling.containers.apply`

## [6.4.7] - 2023-06-22
### Fixed
- Consistently return the correct id types in data modeling resource clients

## [6.4.6] - 2023-06-22
### Fixed
- Don't swallow keyword args on Apply classes in Data Modeling client

## [6.4.5] - 2023-06-21
### Added
- Included tuple-notation when retrieving or listing data model instances

### Improved
- Fixed docstring for retrieving data model instances and extended the examples.

## [6.4.4] - 2023-06-21
Some breaking changes to the datamodeling client. We don't expect any more breaking changes,
but we accept the cost of breaking a few consumers now early on the really nail the user experience.
### Added
- ViewId:as_property_ref and ContainerId:as_property_ref to make it easier to create property references.

### Changed
- Renamed ViewCore:as_reference and ContainerCore:as_reference to :as_id() for consistency with other resources.
- Change Instance:properties to be a `MutableMapping[ViewIdentifier, MutableMapping[PropertyIdentifier, PropertyValue]]`, in order to make it easier to consume
- Make VersionedDataModelingId:load accept `tuple[str, str]`
- Rename ConstraintIdentifier to Constraint - it was not an id but the definition itself
- Rename IndexIdentifier to Index - it was not an id but the definition itself
- Rename ContainerPropertyIdentifier to ContainerProperty - it was not an id but the definition itself

### Removed
- Redundant EdgeApply:create method. It simply mirrored the EdgeApply constructor.


## [6.4.3] - 2023-06-15
### Added
- Accept direct relation values as tuples in `EdgeApply`

## [6.4.2] - 2023-06-15
### Changed
- When providing ids as tuples in `instances.retrieve` and `instances.delete` you should not
have to specify the instance type in each tuple

### Fixed
- Bug where edges and nodes would get mixed up on `instances.retrieve`

## [6.4.1] - 2023-06-14
### Fixed
- Add the missing page_count field for diagram detect items.

## [6.4.0] - 2023-06-12
### Added
- Partial support for the instance resource in the Data Modeling API with the implementation
  `client.data_modeling.instances`, the endpoints `list`, `delete`, `retrieve`, and `apply`

## [6.3.2] - 2023-06-08
### Fixed
- Requests being retried around a token refresh cycle, no longer risk getting stuck with an outdated token.

### Added
- `CredentialProviders` subclassing `_OAuthCredentialProviderWithTokenRefresh`, now accepts a new parameter, `token_expiry_leeway_seconds`, controlling how early a token refresh request should be initiated (before it expires).

### Changed
- `CredentialProviders` subclassing `_OAuthCredentialProviderWithTokenRefresh` now uses a safer default of 15 seconds (up from 3 sec) to control how early a token refresh request should be initiated (before it expires).

## [6.3.1] - 2023-06-07
### Fixed
- Signature of `client.data_modeling.views.retrieve` and `client.data_modeling.data_models.retrieve` to always return a list.

## [6.3.0] - 2023-06-07
### Added
- Support for the container resource in the Data Modeling API with the implementation `client.data_modeling.containers`.
- Support for the view resource in the Data Modeling API with the implementation `client.data_modeling.views`.
- Support for the data models resource in the Data Modeling API with the implementation `client.data_modeling.data_models`.

### Removed
- Removed `retrieve_multiple` from the `SpacesAPI` to have a consistent API with the `views`, `containers`, and `data_models`.

## [6.2.2] - 2023-06-05
### Fixed
- Creating function schedules with current user credentials now works (used to fail at runtime with "Could not fetch a valid token (...)" because a session was never created.)

## [6.2.1] - 2023-05-26
### Added
- Data model centric support in transformation

## [6.2.0] - 2023-05-25
### Added
- Support for the spaces resource in the Data Modeling API with the implementation `client.data_modeling.spaces`.

### Improved
- Reorganized documentation to match API documentation.

## [6.1.10] - 2023-05-22
### Fixed
- Data modelling is now GA. Renaming instance_nodes -> nodes and instance_edges -> edges to make the naming in SDK consistent with Transformation API and CLI

## [6.1.9] - 2023-05-16
### Fixed
- Fixed a rare issue with datapoints fetching that could raise `AttributeError` when running with `pyodide`.

## [6.1.8] - 2023-05-12
### Fixed
- ExtractionPipelinesRun:dump method will not throw an error when camel_case=True anymore

## [6.1.7] - 2023-05-11
### Removed
- Removed DMS v2 destination in transformations

## [6.1.6] - 2023-05-11
### Fixed
- `FunctionsAPI.create` now work in Wasm-like Python runtimes such as `pyodide`.

## [6.1.5] - 2023-05-10
### Fixed
- When creating a transformation with a different source- and destination CDF project, the project setting is no longer overridden by the setting in the `CogniteClient` configuration allowing the user to read from the specified source project and write to the specified and potentially different destination project.

## [6.1.4] - 2023-05-08
### Fixed
- Pickling a `CogniteClient` instance with certain `CredentialProvider`s no longer causes a `TypeError: cannot pickle ...` to be raised.

## [6.1.3] - 2023-05-08
### Added
- Add the license of the package in poetry build.

## [6.1.2] - 2023-05-04
### Improved
- The SDK has received several minor bugfixes to be more user-friendly on Windows.

### Fixed
- The utility function `cognite.client.utils.datetime_to_ms` now raises an understandable `ValueError` when unable to convert pre-epoch datetimes.
- Several functions reading and writing to disk now explicitly use UTF-8 encoding

## [6.1.1] - 2023-05-02
### Fixed
- `AttributeError` when passing `pandas.Timestamp`s with different timezones (*of which one was UTC*) to `DatapointsAPI.retrieve_dataframe_in_tz`.
- A `ValueError` is no longer raised when passing `pandas.Timestamp`s in the same timezone, but with different underlying implementations (e.g. `datetime.timezone.utc` / `pytz.UTC` / `ZoneInfo("UTC")`) to `DatapointsAPI.retrieve_dataframe_in_tz`.

## [6.1.0] - 2023-04-28
### Added
- Support for giving `start` and `end` arguments as `pandas.Timestamp` in `DatapointsAPI.retrieve_dataframe_in_tz`.

### Improved
- Type hints for the `DatapointsAPI` methods.

## [6.0.2] - 2023-04-27
### Fixed
- Fixed a bug in `DatapointsAPI.retrieve_dataframe_in_tz` that could raise `AmbiguousTimeError` when subdividing the user-specified time range into UTC intervals (with fixed offset).

## [6.0.1] - 2023-04-20
### Fixed
- Fixed a bug that would cause `DatapointsAPI.retrieve_dataframe_in_tz` to raise an `IndexError` if there were only empty time series in the response.

## [6.0.0] - 2023-04-19
### Removed
- Removed support for legacy auth (API keys, service accounts, login.status)
- Removed the deprecated `extractionPipeline` argument to `client.extraction_pipelines.create`. Only `extraction_pipeline` is accepted now.
- Removed the deprecated `client.datapoints` accessor attribute. The datapoints API can only be accessed through `client.time_series.data` now.
- Removed the deprecated `client.extraction_pipeline_runs` accessor attribute. The extraction pipeline run API can only be accessed through `client.extraction_pipelines.runs` now.
- Removed the deprecated `external_id` attribute on `ExtractionPipelineRun`. This has been replaced with `extpipe_external_id`.

## [5.12.0] - 2023-04-18
### Changed
- Enforce that types are explicitly exported in order to make very strict type checkers happy.

## [5.11.1] - 2023-04-17
### Fixed
- List (and `__call__`) methods for assets, events, files, labels, relationships, sequences and time series now raise if given bad input for `data_set_ids`, `data_set_external_ids`, `asset_subtree_ids` and `asset_subtree_external_ids` instead of ignoring/returning everything.

### Improved
- The listed parameters above have silently accepted non-list input, i.e. single `int` (for `ids`) or single `str` (for `external_ids`). Function signatures and docstrings have now been updated to reflect this "hidden functionality".

## [5.11.0] - 2023-04-17
### Added
- The `DatapointsAPI` now supports time zones with the addition of a new method, `retrieve_dataframe_in_tz`. It does not support individual customization of query parameters (for good reasons, e.g. a DataFrame has a single index).
- Asking for datapoints in a specific time zone, e.g. `America/New_York` or `Europe/London` is now easily accomplished: the user can just pass in their `datetimes` localized to their time zone directly.
- Queries for aggregate datapoints are also supported, with the key feature being automatic handling of daylight savings time (DST) transitions, as this is not supported by the official API. Example usage: A user living in Oslo, Norway, wants daily averages in their local time. In Oslo, the standard time is UTC+1, with UTC+2 during the summer. This means during spring, there is a 23-hour long day when clocks roll 1 hour forward and a 25-hour day during fall.
- New granularities with a longer time span have been added (only to this new method, for now): 'week', 'month', 'quarter' and 'year'. These do not all represent a fixed frequency, but like the example above, neither does for example 'day' when we use time zones without a fixed UTC offset.

## [5.10.5] - 2023-04-13
### Fixed
- Subclasses of `VisionResource` inheriting `.dump` and `to_pandas` now work as expected for attributes storing lists of subclass instances like `Polygon`, `PolyLine`, `ObjectDetection` or `VisionExtractPredictions` directly or indirectly.

## [5.10.4] - 2023-04-13
### Fixed
- A lot of nullable integer attributes ended up as float after calling `.to_pandas`. These are now correctly converted to `dtype=Int64`.

## [5.10.3] - 2023-04-13
### Fixed
- When passing `CogniteResource` classes (like `Asset` or `Event`) to `update`, any labels were skipped in the update (passing `AssetUpdate` works). This has been fixed for all Cognite resource classes.

## [5.10.2] - 2023-04-12
### Fixed
- Fixed a bug that would cause `AssetsAPI.create_hierarchy` to not respect `upsert=False`.

## [5.10.1] - 2023-04-04
### Fixed
- Add missing field `when` (human readable version of the CRON expression) to `FunctionSchedule` class.

## [5.10.0] - 2023-04-03
### Fixed
- Implemented automatic retries for connection errors by default, improving the reliability of the connection to the Cognite API.
- Added a user-readable message to `CogniteConnectionRefused` error for improved user experience.

### Changed
- Introduce a `max_retries_connect` attribute on the global config, and default it to 3.

## [5.9.3] - 2023-03-27
### Fixed
- After creating a schedule for a function, the returned `FunctionSchedule` was missing a reference to the `CogniteClient`, meaning later calls to `.get_input_data()` would fail and raise `CogniteMissingClientError`.
- When calling `.get_input_data()` on a `FunctionSchedule` instance, it would fail and raise `KeyError` if no input data was specified for the schedule. This now returns `None`.

## [5.9.2] - 2023-03-27
### Fixed
- After calling e.g. `.time_series()` or `.events()` on an `AssetList` instance, the resulting resource list would be missing the lookup tables that allow for quick lookups by ID or external ID through the `.get()` method. Additionally, for future-proofing, the resulting resource list now also correctly has a `CogniteClient` reference.

## [5.9.1] - 2023-03-23
### Fixed
- `FunctionsAPI.call` now also works for clients using auth flow `OAuthInteractive`, `OAuthDeviceCode`, and any user-made subclass of `CredentialProvider`.

### Improved
- `FunctionSchedulesAPI.create` now also accepts an instance of `ClientCredentials` (used to be dictionary only).

## [5.9.0] - 2023-03-21
### Added
- New class `AssetHierarchy` for easy verification and reporting on asset hierarchy issues without explicitly trying to insert them.
- Orphan assets can now be reported on (orphan is an asset whose parent is not part of the given assets). Also, `AssetHierarchy` accepts an `ignore_orphans` argument to mimic the old behaviour where all orphans were assumed to be valid.
- `AssetsAPI.create_hierarchy` now accepts two new parameters: `upsert` and `upsert_mode`. These allow the user to do "insert or update" instead of an error being raised when trying to create an already existing asset. Upsert mode controls whether updates should replace/overwrite or just patch (partial update to non-null values only).
- `AssetsAPI.create_hierarchy` now also verifies the `name` parameter which is required and that `id` has not been set.

### Changed
- `AssetsAPI.create_hierarchy` now uses `AssetHierarchy` under the hood to offer concrete feedback on asset hierarchy issues, accessible through attributes on the raised exception, e.g. invalid assets, duplicates, orphans, or any cyclical asset references.

### Fixed
- `AssetsAPI.create_hierarchy`...:
  - Now respects `max_workers` when spawning worker threads.
  - Can no longer raise `RecursionError`. Used to be an issue for asset hierarchies deeper than `sys.getrecursionlimit()` (typically set at 1000 to avoid stack overflow).
  - Is now `pyodide` compatible.

## [5.8.0] - 2023-03-20
### Added
- Support for client certificate authentication to Azure AD.

## [5.7.4] - 2023-03-20
### Added
- Use `X-Job-Token` header for contextualization jobs to reduce required capabilities.

## [5.7.3] - 2023-03-14
### Improved
- For users unknowingly using a too old version of `numpy` (against the SDK dependency requirements), an exception could be raised (`NameError: name 'np' is not defined`). This has been fixed.

## [5.7.2] - 2023-03-10
### Fixed
- Fix method dump in TransformationDestination to ignore None.

## [5.7.1] - 2023-03-10
### Changed
- Split `instances` destination type of Transformations to `nodes` and `edges`.

## [5.7.0] - 2023-03-08
### Removed
- `ExtractionPipelineRunUpdate` was removed as runs are immutable.

### Fixed
- `ExtractionPipelinesRunsAPI` was hiding `id` of runs because `ExtractionPipelineRun` only defined `external_id` which doesn't exist for the "run resource", only for the "parent" ext.pipe (but this is not returned by the API; only used to query).

### Changed
- Rename and deprecate `external_id` in `ExtractionPipelinesRunsAPI` in favour of the more descriptive `extpipe_external_id`. The change is backwards-compatible, but will issue a `UserWarning` for the old usage pattern.

## [5.6.4] - 2023-02-28
### Added
- Input validation on `DatapointsAPI.[insert, insert_multiple, delete_ranges]` now raise on missing keys, not just invalid keys.

## [5.6.3] - 2023-02-23
### Added
- Make the SDK compatible with `pandas` major version 2 ahead of release.

## [5.6.2] - 2023-02-21
### Fixed
- Fixed an issue where `Content-Type` was not correctly set on file uploads to Azure.

## [5.6.1] - 2023-02-20
### Fixed
- Fixed an issue where `IndexError` was raised when a user queried `DatapointsAPI.retrieve_latest` for a single, non-existent time series while also passing `ignore_unknown_ids=True`. Changed to returning `None`, inline with other `retrieve` methods.

## [5.6.0] - 2023-02-16
### Added
- The SDK has been made `pyodide` compatible (to allow running natively in browsers). Missing features are `CredentialProvider`s with token refresh and `AssetsAPI.create_hierarchy`.

## [5.5.2] - 2023-02-15
### Fixed
- Fixed JSON dumps serialization error of instances of `ExtractionPipelineConfigRevision` and all subclasses (`ExtractionPipelineConfig`) as they stored a reference to the CogniteClient as a non-private attribute.

## [5.5.1] - 2023-02-14
### Changed
- Change `CredentialProvider` `Token` to be thread safe when given a callable that does token refresh.

## [5.5.0] - 2023-02-10
### Added
- Support `instances` destination type on Transformations.

## [5.4.4] - 2023-02-06
### Added
- Added user warnings when wrongly calling `/login/status` (i.e. without an API key) and `/token/inspect` (without OIDC credentials).

## [5.4.3] - 2023-02-05
### Fixed
- `OAuthDeviceCode` and `OAuthInteractive` now respect `global_config.disable_ssl` setting.

## [5.4.2] - 2023-02-03
### Changed
- Improved error handling (propagate IDP error message) for `OAuthDeviceCode` and `OAuthInteractive` upon authentication failure.

## [5.4.1] - 2023-02-02
### Fixed
- Bug where create_hierarchy would stop progressing after encountering more than `config.max_workers` failures.

## [5.4.0] - 2023-02-02
### Added
- Support for aggregating metadata keys/values for assets

## [5.3.7] - 2023-02-01
### Improved
- Issues with the SessionsAPI documentation have been addressed, and the `.create()` have been further clarified.

## [5.3.6] - 2023-01-30
### Changed
- A file-not-found error has been changed from `TypeError` to `FileNotFoundError` as part of the validation in FunctionsAPI.

## [5.3.5] - 2023-01-27
### Fixed
- Fixed an atexit-exception (`TypeError: '<' not supported between instances of 'tuple' and 'NoneType'`) that could be raised on PY39+ after fetching datapoints (which uses a custom thread pool implementation).

## [5.3.4] - 2023-01-25
### Fixed
- Displaying Cognite resources like an `Asset` or a `TimeSeriesList` in a Jupyter notebook or similar environments depending on `._repr_html_`, no longer raises `CogniteImportError` stating that `pandas` is required. Instead, a warning is issued and `.dump()` is used as fallback.

## [5.3.3] - 2023-01-24
### Added
- New parameter `token_cache_path` now accepted by `OAuthInteractive` and `OAuthDeviceCode` to allow overriding location of token cache.

### Fixed
- Platform dependent temp directory for the caching of the token in `OAuthInteractive` and `OAuthDeviceCode` (no longer crashes at exit on Windows).

## [5.3.2] - 2023-01-24
### Security
- Update `pytest` and other dependencies to get rid of dependency on the `py` package (CVE-2022-42969).

## [5.3.1] - 2023-01-20
### Fixed
- Last possible valid timestamp would not be returned as first (if first by some miracle...) by the `TimeSeries.first` method due to `end` being exclusive.

## [5.3.0] - 2023-01-20
### Added
- `DatapointsAPI.retrieve_latest` now support customising the `before` argument, by passing one or more objects of the newly added `LatestDatapointQuery` class.

## [5.2.0] - 2023-01-19
### Changed
- The SDK has been refactored to support `protobuf>=3.16.0` (no longer requires v4 or higher). This was done to fix dependency conflicts with several popular Python packages like `tensorflow` and `streamlit` - and also Azure Functions - that required major version 3.x of `protobuf`.

## [5.1.1] - 2023-01-19
### Changed
- Change RAW rows insert chunk size to make individual requests faster.

## [5.1.0] - 2023-01-03
### Added
- The diagram detect function can take file reference objects that contain file (external) id as well as a page range. This is an alternative to the lists of file ids or file external ids that are still possible to use. Page ranges were not possible to specify before.

## [5.0.2] - 2022-12-21
### Changed
- The valid time range for datapoints has been increased to support timestamps up to end of the year 2099 in the TimeSeriesAPI. The utility function `ms_to_datetime` has been updated accordingly.

## [5.0.1] - 2022-12-07
### Fixed
- `DatapointsArray.dump` would return timestamps in nanoseconds instead of milliseconds when `convert_timestamps=False`.
- Converting a `Datapoints` object coming from a synthetic datapoints query to a `pandas.DataFrame` would, when passed `include_errors=True`, starting in version `5.0.0`, erroneously cast the `error` column to a numeric data type and sort it *before* the returned values. Both of these behaviours have been reverted.
- Several documentation issues: Missing methods, wrong descriptions through inheritance and some pure visual/aesthetic.

## [5.0.0] - 2022-12-06
### Improved
- Greatly increased speed of datapoints fetching (new adaptable implementation and change from `JSON` to `protobuf`), especially when asking for... (measured in fetched `dps/sec` using the new `retrieve_arrays` method, with default settings for concurrency):
  - A large number of time series
    - 200 ts: ~1-4x speedup
    - 8000 ts: ~4-7x speedup
    - 20k-100k ts: Up to 20x faster
  - Very few time series (1-3)
    - Up to 4x faster
  - Very dense time series (>>10k dps/day)
    - Up to 5x faster
  - Any query for `string` datapoints
    - Faster the more dps, e.g. single ts, 500k: 6x speedup
- Peak memory consumption (for numeric data) is 0-55 % lower when using `retrieve` and 65-75 % lower for the new `retrieve_arrays` method.
- Fetching newly inserted datapoints no longer suffers from (potentially) very long wait times (or timeout risk).
- Converting fetched datapoints to a Pandas `DataFrame` via `to_pandas()` has changed from `O(N)` to `O(1)`, i.e., speedup no longer depends on the number of datapoints and is typically 4-5 orders of magnitude faster (!). NB: Only applies to `DatapointsArray` as returned by the `retrieve_arrays` method.
- Full customizability of queries is now available for *all retrieve* endpoints, thus the `query()` is no longer needed and has been removed. Previously only `aggregates` could be individually specified. Now all parameters can be passed either as top-level or as *individual settings*, even `ignore_unknown_ids`. This is now aligned with the API (except `ignore_unknown_ids` making the SDK arguably better!).
- Documentation for the retrieve endpoints has been overhauled with lots of new usage patterns and better examples. **Check it out**!
- Vastly better test coverage for datapoints fetching logic. You may have increased trust in the results from the SDK!

### Added
- New required dependency, `protobuf`. This is currently only used by the DatapointsAPI, but other endpoints may be changed without needing to release a new major version.
- New optional dependency, `numpy`.
- A new datapoints fetching method, `retrieve_arrays`, that loads data directly into NumPy arrays for improved speed and *much* lower memory usage.
- These arrays are stored in the new resource types `DatapointsArray` with corresponding container (list) type, `DatapointsArrayList` which offer much more efficient memory usage. `DatapointsArray` also offer zero-overhead pandas-conversion.
- `DatapointsAPI.insert` now also accepts `DatapointsArray`. It also does basic error checking like making sure the number of datapoints match the number of timestamps, and that it contains raw datapoints (as opposed to aggregate data which raises an error). This also applies to `Datapoints` input.
- `DatapointsAPI.insert_multiple` now accepts `Datapoints` and `DatapointsArray` as part of the (possibly) multiple inputs. Applies the same error checking as `insert`.

### Changed
- Datapoints are no longer fetched using `JSON`: the age of `protobuf` has begun.
- The main way to interact with the `DatapointsAPI` has been moved from `client.datapoints` to `client.time_series.data` to align and unify with the `SequenceAPI`. All example code has been updated to reflect this change. Note, however, that the `client.datapoints` will still work until the next major release, but will until then issue a `DeprecationWarning`.
- All parameters to all retrieve methods are now keyword-only (meaning no positional arguments are supported).
- All retrieve methods now accept a string for the `aggregates` parameter when asking for just one, e.g. `aggregates="max"`. This short-cut avoids having to wrap it inside a list. Both `snake_case` and `camelCase` are supported.
- The utility function `datetime_to_ms` no longer issues a `FutureWarning` on missing timezone information. It will now interpret naive `datetime`s as local time as is Python's default interpretation.
- The utility function `ms_to_datetime` no longer issues a `FutureWarning` on returning a naive `datetime` in UTC. It will now return an aware `datetime` object in UTC.
- All data classes in the SDK that represent a Cognite resource type have a `to_pandas` (or `to_geopandas`) method. Previously, these had various defaults for the `camel_case` parameter, but they have all been changed to `False`.
- All retrieve methods (when passing dict(s) with query settings) now accept identifier and aggregates in snake case (and camel case for convenience / backwards compatibility). Note that all newly added/supported customisable parameters (e.g. `include_outside_points` or `ignore_unknown_ids` *must* be passed in snake case or a `KeyError` will be raised.)
- The method `DatapointsAPI.insert_dataframe` has new default values for `dropna` (now `True`, still being applied on a per-column basis to not lose any data) and `external_id_headers` (now `True`, disincentivizing the use of internal IDs).
- The previous fetching logic awaited and collected all errors before raising (through the use of an "initiate-and-forget" thread pool). This is great, e.g., updates/inserts to make sure you are aware of all partial changes. However, when reading datapoints, a better option is to just fail fast (which it does now).
- `DatapointsAPI.[retrieve/retrieve_arrays/retrieve_dataframe]` no longer requires `start` (default: `0`, i.e. 1970-01-01) and `end` (default: `now`). This is now aligned with the API.
- Additionally, `DatapointsAPI.retrieve_dataframe` no longer requires `granularity` and `aggregates`.
- All retrieve methods accept a list of full query dictionaries for `id` and `external_id` giving full flexibility for all individual settings: `start`, `end`, `aggregates`, `granularity`, `limit`, `include_outside_points`, `ignore_unknown_ids`.
- Aggregates returned now include the time period(s) (given by the `granularity` unit) that `start` and `end` are part of (as opposed to only "fully in-between" points). This change is the *only breaking change* to the `DatapointsAPI.retrieve` method for aggregates and makes it so that the SDK match manual queries sent using e.g. `curl` or Postman. In other words, this is now aligned with the API.
Note also that this is a **bugfix**: Due to the SDK rounding differently than the API, you could supply `start` and `end` (with `start < end`) and still be given an error that `start is not before end`. This can no longer happen.
- Fetching raw datapoints using `include_outside_points=True` now returns both outside points (if they exist), regardless of `limit` setting (this is the *only breaking change* for limited raw datapoint queries; unlimited queries are fully backwards compatible). Previously the total number of points was capped at `limit`, thus typically only returning the first. Now up to `limit+2` datapoints are always returned. This is now aligned with the API.
- When passing a relative or absolute time specifier string like `"2w-ago"` or `"now"`, all time series in the same query will use the exact same value for 'now' to avoid any inconsistencies in the results.
- Fetching newly inserted datapoints no longer suffers from very long wait times (or timeout risk) as the code's dependency on `count` aggregates has been removed entirely (implementation detail) which could delay fetching by anything between a few seconds to several minutes/go to timeout while the aggregate was computed on-the-fly. This was mostly a problem for datapoints inserted into low-priority time periods (far away from current time).
- Asking for the same time series any number of times no longer raises an error (from the SDK), which is useful for instance when fetching disconnected time periods. This is now aligned with the API. Thus, the custom exception `CogniteDuplicateColumnsError` is no longer needed and has been removed from the SDK.
- ...this change also causes the `.get` method of `DatapointsList` and `DatapointsArrayList` to now return a list of `Datapoints` or `DatapointsArray` respectively *when duplicated identifiers are queried*. For data scientists and others used to `pandas`, this syntax is familiar to the slicing logic of `Series` and `DataFrame` when used with non-unique indices.
There is also a very subtle **bugfix** here: since the previous implementation allowed the same time series to be specified by both its `id` and `external_id`, using `.get` to access it would always yield the settings that were specified by the `external_id`. This will now return a `list` as explained above.
- `Datapoints` and `DatapointsArray` now store the `granularity` string given by the user (when querying aggregates) which allows both `to_pandas` methods (on `DatapointsList` and `DatapointsArrayList` as well) to accept `include_granularity_name` that appends this to the end of the column name(s).
- Datapoints fetching algorithm has changed from one that relies on up-to-date and correct `count` aggregates to be fast (with fallback on serial fetching when missing/unavailable), to recursively (and reactively) splitting the time-domain into smaller and smaller pieces, depending on the discovered-as-fetched density-distribution of datapoints in time and the number of available workers/threads. The new approach also has the ability to group more than 1 (one) time series per API request (when beneficial) and short-circuit once a user-given limit has been reached (if/when given). This method is now used for *all types of queries*; numeric raw-, string raw-, and aggregate datapoints.

#### Change: `retrieve_dataframe`
- Previously, fetching was constricted (🐍) to either raw- OR aggregate datapoints. This restriction has been lifted and the method now works exactly like the other retrieve-methods (with a few extra options relevant only for pandas `DataFrame`s).
- Used to fetch time series given by `id` and `external_id` separately - this is no longer the case. This gives a significant, additional speedup when both are supplied.
- The `complete` parameter has been removed and partially replaced by `uniform_index (bool)` which covers a subset of the previous features (with some modifications: now gives a uniform index all the way from the first given `start` to the last given `end`). Rationale: Old method had a weird and had unintuitive syntax (passing a string using commas to separate options).
- Interpolating, forward-filling or in general, imputation (also prev. controlled via the `complete` parameter) is completely removed as the resampling logic *really* should be up to the user fetching the data to decide, not the SDK.
- New parameter `column_names` (as already used in several existing `to_pandas` methods) decides whether to pick `id`s or `external_id`s as the dataframe column names. Previously, when both were supplied, the dataframe ended up with a mix.
Read more below in the removed section or check out the method's updated documentation.
- The ordering of columns for aggregates is now always chronological instead of the somewhat arbitrary choice made in `Datapoints.__init__`, (since `dict`s keep insertion order in newer python versions and instance variables lives in `__dict__`)).
- New parameter `include_granularity_name` that appends the specified granularity to the column names if passed as `True`. Mimics the behaviour of the older, well-known argument `include_aggregate_name`, but adds after: `my-ts|average|13m`.

### Fixed
- `CogniteClientMock` has been updated with 24 missing APIs (including sub-composited APIs like `FunctionsAPI.schedules`) and is now used internally in testing instead of a similar, additional implementation.
- Loads of `assert`s meant for the SDK user have been changed to raising exceptions instead as a safeguard since `assert`s are ignored when running in optimized mode `-O` (or `-OO`).

### Fixed: Extended time domain
- `TimeSeries.[first/count/latest]()` now work with the expanded time domain (minimum age of datapoints was moved from 1970 to 1900, see [4.2.1]).
  - `TimeSeries.latest()` now supports the `before` argument similar to `DatapointsAPI.retrieve_latest`.
  - `TimeSeries.first()` now considers datapoints before 1970 and after "now".
  - `TimeSeries.count()` now considers datapoints before 1970 and after "now" and will raise an error for string time series as `count` (or any other aggregate) is not defined.
- `DatapointsAPI.retrieve_latest` would give latest datapoint `before="now"` when given `before=0` (1970) because of a bad boolean check. Used to not be a problem since there were no data before epoch.
- The utility function `ms_to_datetime` no longer raises `ValueError` for inputs from before 1970, but will raise for input outside the allowed minimum- and maximum supported timestamps in the API.
**Note**: that support for `datetime`s before 1970 may be limited on Windows, but `ms_to_datetime` should still work (magic!).

### Fixed: Datapoints-related
- **Critical**: Fetching aggregate datapoints now works properly with the `limit` parameter. In the old implementation, `count` aggregates were first fetched to split the time domain efficiently - but this has little-to-no informational value when fetching *aggregates* with a granularity, as the datapoints distribution can take on "any shape or form". This often led to just a few returned batches of datapoints due to miscounting (e.g. as little as 10% of the actual data could be returned(!)).
- Fetching datapoints using `limit=0` now returns zero datapoints, instead of "unlimited". This is now aligned with the API.
- Removing aggregate names from the columns in a Pandas `DataFrame` in the previous implementation used `Datapoints._strip_aggregate_name()`, but this had a bug: Whenever raw datapoints were fetched all characters after the last pipe character (`|`) in the tag name would be removed completely. In the new version, the aggregate name is only added when asked for.
- The method `Datapoints.to_pandas` could return `dtype=object` for numeric time series when all aggregate datapoints were missing; which is not *that* unlikely, e.g., when using `interpolation` aggregate on a `is_step=False` time series with datapoints spacing above one hour on average. In such cases, an object array only containing `None` would be returned instead of float array dtype with `NaN`s. Correct dtype is now enforced by an explicit `pandas.to_numeric()` cast.
- Fixed a bug in all `DatapointsAPI` retrieve-methods when no time series was/were found, a single identifier was *not* given (either list of length 1 or all given were missing), `ignore_unknown_ids=True`, and `.get` was used on the empty returned `DatapointsList` object. This would raise an exception (`AttributeError`) because the mappings from `id` or `external_id` to `Datapoints` were not defined on the object (only set when containing at least 1 resource).

### Removed
- Method: `DatapointsAPI.query`. No longer needed as all "optionality" has been moved to the three `retrieve` methods.
- Method: `DatapointsAPI.retrieve_dataframe_dict`. Rationale: Due to its slightly confusing syntax and return value, it basically saw no use "in the wild".
- Custom exception: `CogniteDuplicateColumnsError`. No longer needed as the retrieve endpoints now support duplicated identifiers to be passed (similar to the API).
- All convenience methods related to plotting and the use of `matplotlib`. Rationale: No usage and low utility value: the SDK should not be a data science library.

## [4.11.3] - 2022-11-17
### Fixed
- Fix FunctionCallsAPI filtering

## [4.11.2] - 2022-11-16
### Changed
- Detect endpoint (for Engineering Diagram detect jobs) is updated to spawn and handle multiple jobs.
### Added
- `DetectJobBundle` dataclass: A way to manage multiple files and jobs.

## [4.11.1] - 2022-11-15
### Changed
- Update doc for Vision extract method
- Improve error message in `VisionExtractJob.save_annotations`

## [4.11.0] - 2022-10-17
### Added
- Add `compute` method to `cognite.client.geospatial`

## [4.10.0] - 2022-10-13
### Added
- Add `retrieve_latest` method to `cognite.client.sequences`
- Add support for extending the expiration time of download links returned by `cognite.client.files.retrieve_download_urls()`

## [4.9.0] - 2022-10-10
### Added
- Add support for extraction pipeline configuration files
### Deprecated
- Extraction pipeline runs has been moved from `client.extraction_pipeline_runs` to `client.extraction_pipelines.runs`

## [4.8.1] - 2022-10-06
### Fixed
- Fix `__str__` method of `TransformationSchedule`

## [4.8.0] - 2022-09-30
### Added
- Add operations for geospatial rasters

## [4.7.1] - 2022-09-29
### Fixed
- Fixed the `FunctionsAPI.create` method for Windows-users by removing
  validation of `requirements.txt`.

## [4.7.0] - 2022-09-28
### Added
- Support `tags` on `transformations`.

### Changed
- Change geospatial.aggregate_features to support `aggregate_output`

## [4.5.4] - 2022-09-19
### Fixed
- The raw rows insert endpoint is now subject to the same retry logic as other idempotent endpoints.

## [4.5.3] - 2022-09-15
### Fixed
- Fixes the OS specific issue where the `requirements.txt`-validation failed
  with `Permission Denied` on Windows.

## [4.5.2] - 2022-09-09
### Fixed
- Fixes the issue when updating transformations with new nonce credentials

## [4.5.1] - 2022-09-08
### Fixed
- Don't depend on typing_extensions module, since we don't have it as a dependency.

## [4.5.0] - 2022-09-08
### Added
- Vision extract implementation, providing access to the corresponding [Vision Extract API](https://docs.cognite.com/api/v1/#tag/Vision).

## [4.4.3] - 2022-09-08
### Fixed
- Fixed NaN/NA value check in geospatial FeatureList

## [4.4.2] - 2022-09-07
### Fixed
- Don't import numpy in the global space in geospatial module as it's an optional dependency

## [4.4.1] - 2022-09-06
### Fixed
- Fixed FeatureList.from_geopandas to handle NaN values

## [4.4.0] - 2022-09-06
### Changed
- Change geospatial.aggregate_features to support order_by

## [4.3.0] - 2022-09-06
### Added
- Add geospatial.list_features

## [4.2.1] - 2022-08-23
### Changed
- Change timeseries datapoints' time range to start from 01.01.1900

## [4.2.0] - 2022-08-23
### Added
- OAuthInteractive credential provider. This credential provider will redirect you to a login page
and require that the user authenticates. It will also cache the token between runs.
- OAuthDeviceCode credential provider. Display a device code to enter into a trusted device.
It will also cache the token between runs.

## [4.1.2] - 2022-08-22
### Fixed
- geospatial: support asset links for features

## [4.1.1] - 2022-08-19
### Fixed
- Fixed the issue on SDK when Python installation didn't include pip.

### Added
- Added Optional dependency called functions. Usage: `pip install "cognite-sdk[functions]"`

## [4.1.0] - 2022-08-18
### Added
- ensure_parent parameter to client.raw.insert_dataframe method

## [4.0.1] - 2022-08-17
### Added
- OAuthClientCredentials now supports token_custom_args.

## [4.0.0] - 2022-08-15
### Changed
- Client configuration no longer respects any environment variables. There are other libraries better
suited for loading configuration from the environment (such as builtin `os` or `pydantic`). There have also
been several reports of envvar name clash issues in tools built on top the SDK. We therefore
consider this something that should be handled by the application consuming the SDK. All configuration of
`cognite.client.CogniteClient` now happens using a `cognite.client.ClientConfig` object. Global configuration such as
`max_connection_pool_size` and other options which apply to all client instances are now configured through
the `cognite.client.global_config` object which is an instance of `cognite.client.GlobalConfig`. Examples
have been added to the docs.
- Auth has been reworked. The client configuration no longer accepts the `api_key` and `token_...` arguments.
It accepts only a single `credentials` argument which must be a `CredentialProvider` object. A few
implementations have been provided (`APIKey`, `Token`, `OAuthClientCredentials`). Example usage has
been added to the docs. More credential provider implementations will be added in the future to accommodate
other OAuth flows.

### Fixed
- A bug in the Functions SDK where the lifecycle of temporary files was not properly managed.

## [3.9.0] - 2022-08-11
### Added
- Moved Cognite Functions from Experimental SDK to Main SDK.

## [3.8.0] - 2022-08-11
### Added
- Add ignore_unknown_ids parameter to sequences.retrieve_multiple

## [3.7.0] - 2022-08-10
### Changed
- Changed grouping of Sequence rows on insert. Each group now contains at most 100k values and at most 10k rows.

## [3.6.1] - 2022-08-10
### Fixed
- Fixed a minor casing error for the geo_location field on files

### Added
- Add ignore_unknown_ids parameter to files.retrieve_multiple

## [3.5.0] - 2022-08-10
### Changed
- Improve type annotations. Use overloads in more places to help static type checkers.

## [3.4.3] - 2022-08-10
### Changed
- Cache result from pypi version check so it's not executed for every client instantiation.

## [3.4.2] - 2022-08-09
### Fixed
- Fix the wrong destination name in transformations.

## [3.4.1] - 2022-08-01
### Fixed
- fixed exception when printing exceptions generated on transformations creation/update.

## [3.4.0] - 2022-07-25
### Added
- added support for nonce authentication on transformations

### Changed
- if no source or destination credentials are provided on transformation create, an attempt will be made to create a session with the CogniteClient credentials, if it succeeds, the acquired nonce will be used.
- if OIDC credentials are provided on transformation create/update, an attempt will be made to create a session with the given credentials. If it succeeds, the acquired nonce credentials will replace the given client credentials before sending the request.

## [3.3.0] - 2022-07-21
### Added
- added the sessions API

## [3.2.0] - 2022-07-15
### Removed
- Unused cognite.client.experimental module

## [3.1.0] - 2022-07-13
### Changed
- Helper functions for conversion to/from datetime now warns on naive datetimes and their interpretation.
### Fixed
- Helper function `datetime_to_ms` now accepts timezone aware datetimes.

## [3.0.1] - 2022-07-13
### Fixed
- fixed missing README.md in package

## [3.0.0] - 2022-07-12
### Changed
- Poetry build, one single package "cognite-sdk"
- Require python 3.8 or greater (used to be 3.5 or greater)
### Removed
- support for root_asset_id and root_asset_external_id filters. use asset subtree filters instead.

## [2.56.1] - 2022-06-22
### Added
- Time series property `is_step` can now be updated.

## [2.56.0] - 2022-06-21
### Added
- added the diagrams API

## [2.55.0] - 2022-06-20
### Fixed
- Improve geospatial documentation and implement better parameter resilience for filter and feature type update

## [2.54.0] - 2022-06-17
### Added
- Allow to set the chunk size when creating or updating geospatial features

## [2.53.1] - 2022-06-17
### Fixed
- Fixed destination type decoding of `transformation.destination`

## [2.53.0] - 2022-06-16
### Added
- Annotations implementation, providing access to the corresponding [Annotations API](https://docs.cognite.com/api/v1/#tag/Annotations).
    - Added `Annotation`, `AnnotationFilter`, `AnnotationUpdate` dataclasses to `cognite.client.data_classes`
    - Added `annotations` API to `cognite.client.CogniteClient`
    - **Create** annotations with `client.annotations.create` passing `Annotation` instance(s)
    - **Suggest** annotations with `client.annotations.suggest` passing `Annotation` instance(s)
    - **Delete** annotations with `client.annotations.delete` passing the id(s) of annotation(s) to delete
    - **Filter** annotations with `client.annotations.list` passing a `AnnotationFilter `dataclass instance or a filter `dict`
    - **Update** annotations with `client.annotations.update` passing updated `Annotation` or `AnnotationUpdate` instance(s)
    - **Get single** annotation with `client.annotations.retrieve` passing the id
    - **Get multiple** annotations with `client.annotations.retrieve_multiple` passing the ids

### Changed
- Reverted the optimizations introduced to datapoints fetching in 2.47.0 due to buggy implementation.

## [2.51.0] - 2022-06-13
### Added
- added the new geo_location field to the Asset resource

## [2.50.2] - 2022-06-09
### Fixed
- Geospatial: fix FeatureList.from_geopandas issue with optional properties

## [2.50.1] - 2022-06-09
### Fixed
- Geospatial: keep feature properties as is

## [2.50.0] - 2022-05-30
### Changed
- Geospatial: deprecate update_feature_types and add patch_feature_types

## [2.49.1] - 2022-05-19
### Changed
- Geospatial: Support dataset

## [2.49.0] - 2022-05-09
### Changed
- Geospatial: Support output selection for getting features by ids

## [2.48.0] - 2022-05-09
### Removed
- Experimental model hosting API

## [2.47.0] - 2022-05-02
### Changed
- Performance gain for `datapoints.retrieve` by grouping together time series in single requests against the underlying API.

## [2.46.1] - 2022-04-22
### Changed
- POST requests to the `sessions/revoke`-endpoint are now automatically retried
- Fix retrieval of empty raster in experimental geospatial api: http 204 as ok status

## [2.45.0] - 2022-03-25
### Added
- support `sequence_rows` destination type on Transformations.

## [2.44.1] - 2022-03-24
### Fixed
- fix typo in `data_set_ids` parameter type on `transformations.list`.

## [2.44.0] - 2022-03-24
### Added
- support conflict mode parameter on `transformations.schema.retrieve`.

## [2.43.1] - 2022-03-24
### Added
- update pillow dependency 9.0.0 -> 9.0.1

## [2.43.0] - 2022-03-24
### Added
- new list parameters added to `transformations.list`.

## [2.42.0] - 2022-02-25
### Added
- FeatureList.from_geopandas() improvements

### Fixed
- example for templates view.

## [2.41.0] - 2022-02-16
### Added
- support for deleting properties and search specs in GeospatialAPI.update_feature_types(...).

## [2.40.1] - 2022-02-15
### Fixed
- geospatial examples.

## [2.40.0] - 2022-02-11
### Added
- dataSetId support for transformations.

## [2.39.1] - 2022-01-25
### Added
- pandas and geospatial dependencies optional for cognite-sdk-core.

## [2.39.0] - 2022-01-20
### Added
- geospatial API support

## [2.38.6] - 2022-01-14
### Added
- add the possibility to cancel transformation jobs.

## [2.38.5] - 2022-01-12
### Fixed
- Bug where creating/updating/deleting more than 5 transformation schedules in a single call would fail.

## [2.38.4] - 2021-12-23
### Fixed
- Bug where list generator helper will return more than chunk_size items.

## [2.38.3] - 2021-12-13
### Fixed
- Bug where client consumes all streaming content when logging request.

## [2.38.2] - 2021-12-09
### Added
- add the possibility to pass extra body fields to APIClient._create_multiple.

## [2.38.1] - 2021-12-07
### Fixed
- Bug where loading `transformations.jobs` from JSON fails for raw destinations.

## [2.38.0] - 2021-12-06
### Added
- `transformations` api client, which allows the creation, deletion, update, run and retrieval of transformations.
- `transformations.schedules` api client, which allows the schedule, unschedule and retrieval of recurring runs of a transformation.
- `transformations.notifications` api client, which allows the creation, deletion and retrieval of transformation email notifications.
- `transformations.schema` api client, which allows the retrieval of the expected schema of sql transformations based on the destination data type.
- `transformations.jobs` api client, which retrieves the  status of transformation runs.

## [2.37.1] - 2021-12-01
### Fixed
- Bug where `sequences` full update attempts to "set" column spec. "set" is not supported for sequence column spec.

## [2.37.0] - 2021-11-30
### Added
- Added support for retrieving file download urls

## [2.36.0] - 2021-11-30
### Fixed
- Changes default JSON `.dumps()` behaviour to be in strict compliance with the standard: if any NaNs or +/- Infs are encountered, an exception will now be raised.

## [2.35.0] - 2021-11-29
### Added
- Added support for `columns` update on sequences
- Added support for `data_set_id` on template views

### Security
- Disallow downloading files to path outside download directory in `files.download()`.

## [2.32.0] - 2021-10-04
### Added
 - Support for extraction pipelines

## [2.31.1] - 2021-09-30
### Fixed
- Fixed a bug related to handling of binary response payloads.

## [2.31.0] - 2021-08-26
### Added
- View resolver for template fields.

## [2.30.0] - 2021-08-25
### Added
- Support for Template Views

## [2.29.0] - 2021-08-16
### Added
- Raw rows are retrieved using parallel cursors when no limit is set.

## [2.28.2] - 2021-08-12
### Added
- Relationships now supports `partitions` parameter for [parallel retrieval](https://docs.cognite.com/api/v1/#section/Parallel-retrieval)

## [2.28.1] - 2021-08-10
### Changed
- debug mode now logs response payload and headers.

## [2.27.0] - 2021-07-20

### Fixed
- When using CogniteClient with the client-secret auth flow, the object would not be pickle-able (e.g. when using multiprocessing) because of an anonymous function.

## [2.26.1] - 2021-07-20

### Changed
- Optimization. Do not get windows if remaining data points is 0. Reduces number of requests when asking for 100k data points/10k aggregates from 2 to 1.

## [2.26.0] - 2021-07-08

### Added
- Support for set labels on AssetUpdate

## [2.25.0] - 2021-07-06

### Added
- filter_nodes function to ThreeDRevisionsAPI

## [2.24.0] - 2021-06-28

### Added
- ignore_unknown_ids flag to Relationships delete method

## [2.23.0] - 2021-06-25

### Added
- insert_dataframe and retrieve_dataframe methods to the Raw client

## [2.22.0] - 2021-06-22

### Added
- More contextualization job statuses
### Changed
- Refactor contextualization constant representation

## [2.21.0] - 2021-06-21

### Added
- Datasets support for labels

## [2.20.0] - 2021-06-18

### Added
- rows() in RawRowsAPI support filtering with `columns` and `min/maxLastUpdatedTime`

## [2.19.0] - 2021-05-11

### Added
- Support for /token/inspect endpoint

## [2.18.2] - 2021-04-23

### Fixed
- Bug in templates instances filter that would cause `template_names` to be ignored.

## [2.18.1] - 2021-04-22

### Added
- Configure file download/upload timeouts with `COGNITE_FILE_TRANSFER_TIMEOUT` environment variable or
`file_transfer_timeout` parameter on `CogniteClient`.

### Changed
- Increased default file transfer timeout from 180 to 600 seconds
- Retry more failure modes (read timeouts, 502, 503, 504) for files upload/download requests.

## [2.18.0] - 2021-04-20

### Changed
- `COGNITE_DISABLE_SSL` now also covers ssl verification on IDP endpoints used for generating tokens.


## [2.17.1] - 2021-04-15

### Added
- `created_time`, and `last_updated_time` to template data classes.
- `data_set_id` to template instance data class.


## [2.17.0] - 2021-03-26

### Changed
- Ignore exceptions from pypi version check and reduce its timeout to 5 seconds.

### Fixed
- Only 200/201/202 is treated as successful response. 301 led to json decoding errors -
now handled gracefully.
- datasets create limit was set to 1000 in the sdk, leading to cases of 400 from the api where the limit is 10.

### Added
- Support for specifying proxies in the CogniteClient constructor

### Removed
- py.typed file. Will not declare library as typed until we run a typechecker on the codebase.


## [2.16.0] - 2021-03-26

### Added
- support for templates.
- date-based `cdf-version` header.

## [2.15.0] - 2021-03-22

### Added
- `createdTime` field on raw dbs and tables.

## [2.14.0] - 2021-03-18

### Added
- dropna argument to insert_dataframe method in DatapointsAPI

## [2.13.0] - 2021-03-16

### Added
- `sortByNodeId` and `partitions` query parameters to `list_nodes` method.

## [2.12.2] - 2021-03-11

### Fixed
- CogniteAPIError raised (instead of internal KeyError) when inserting a RAW row without a key.

## [2.12.1] - 2021-03-09

### Fixed
- CogniteMissingClientError raised when creating relationship with malformed body.

## [2.12.0] - 2021-03-08

### Changed
- Move Entity matching API from beta to v1.

## [2.11.1] - 2021-02-18

### Changed
- Resources are now more lenient on which types they accept in for labels
- Entity matching fit will flatten dictionaries and resources to "metadata.subfield" similar to pipelines.

### Added
- Relationships now support update

## [2.10.7] - 2021-02-02

### Fixed
- Relationships API list calls via the generator now support `chunk_size` as parameter.

## [2.10.6] - 2021-02-02

### Fixed
- Retry urllib3.NewConnectionError when it isn't in the context of a ConnectionRefusedError

## [2.10.5] - 2021-01-25

### Fixed
- Fixed asset subtree not returning an object with id->item cache for use in .get

## [2.10.4] - 2020-12-14

### Changed
- Relationships filter will now chain filters on large amounts of sources or targets in batches of 1000 rather than 100.


## [2.10.3] - 2020-12-09

### Fixed
- Retries now have backup time tracking per request, rather than occasionally shared between threads.
- Sequences delete ranges now no longer gives an error if no data is present

## [2.10.2] - 2020-12-08

### Fixed
- Set geoLocation.type in files to "Feature" if missing

## [2.10.1] - 2020-12-03

### Added
- Chaining of requests to the relationships list method,
allowing the method to take arbitrarily long lists for `source_external_ids` and `target_external_ids`

## [2.10.0] - 2020-12-01

### Added
- Authentication token generation and lifecycle management

## [2.9.0] - 2020-11-25

### Added
- Entity matching API is now available in the beta client.

## [2.8.0] - 2020-11-23

### Changed
- Move relationships to release python SDK

## [2.7.0] - 2020-11-10

### Added
- `fetch_resources` parameter to the relationships `list` and `retrieve_multiple` methods, which attempts to fetch the resource referenced in the relationship.

## [2.6.4] - 2020-11-10

### Fixed
- Fixed a bug where 429 was not retried on all endpoints

## [2.6.3] - 2020-11-10

### Fixed
- Resource metadata should be able to set empty using `.metadata.set(None)` or `.metadata.set({})`.

## [2.6.2] - 2020-11-05

### Fixed
- Asset retrieve subtree should return empty AssetList if asset does not exist.

## [2.6.1] - 2020-10-30

### Added
- `geospatial` to list of valid relationship resource types.

## [2.6.0] - 2020-10-26

### Changed
- Relationships list should take dataset internal and external id as different parameters.

## [2.5.4] - 2020-10-22

### Fixed
- `_is_retryable` didn't handle clusters with a dash in the name.

## [2.5.3] - 2020-10-14

### Fixed
- `delete_ranges` didn't cast string timestamp into number properly.

## [2.5.2] - 2020-10-06

### Fixed
- `labels` in FileMetadata is not cast correctly to a list of `Label` objects.

## [2.5.1] - 2020-10-01
- Include `py.typed` file in sdk distribution

## [2.5.0] - 2020-09-29

### Added
- Relationships beta support.

### Removed
- Experimental Model Hosting client.

## [2.4.3] - 2020-09-18
- Increase raw rows list limit to 10,000

## [2.4.2] - 2020-09-10
- Fixed a bug where urls with query parameters were excluded from the retryable endpoints.

## [2.4.1] - 2020-09-09

### Changed
- Generator-based listing now supports partitions. Example:
  ``` python
  for asset in client.assets(partitions=10):
    # do something
  ```

## [2.4.0] - 2020-08-31

### Added
- New 'directory' in Files

## [2.3.0] - 2020-08-25

### Changed
- Add support for mypy and other type checking tools by adding packaging type information

## [2.2.2] - 2020-08-18

### Fixed
- HTTP transport logic to better handle retrying of connection errors
- read timeouts will now raise a CogniteReadTimeout
- connection errors will now raise a CogniteConnectionError, while connection refused errors will raise the more
 specific CogniteConnectionRefused exception.

### Added
- Jitter to exponential backoff on retries

### Changed
- Make HTTP requests no longer follow redirects by default
- All exceptions now inherit from CogniteException

## [2.2.1] - 2020-08-17

### Added
- Fixed a bug where `/timeseries/list` was missing from the retryable endpoints.

## [2.2.0] - 2020-08-17

### Added
- Files labelling support

## [2.1.2] - 2020-08-13

### Fixed
- Fixed a bug where only v1 endpoints (not playground) could be added as retryable

## [2.1.1] - 2020-08-13

### Fixed
- Calls to datapoints `retrieve_dataframe` with `complete="fill"` would break using Pandas version 1.1.0 because it raises TypeError when calling `.interpolate(...)` on a dataframe with no columns.

## [2.1.0] - 2020-07-22

### Added
- Support for passing a single string to `AssetUpdate().labels.add` and `AssetUpdate().labels.remove`. Both a single string and a list of strings is supported. Example:
  ```python
  # using a single string
  my_update = AssetUpdate(id=1).labels.add("PUMP").labels.remove("VALVE")
  res = client.assets.update(my_update)

  # using a list of strings
  my_update = AssetUpdate(id=1).labels.add(["PUMP", "ROTATING_EQUIPMENT"]).labels.remove(["VALVE"])
  res = client.assets.update(my_update)
  ```

## [2.0.0] - 2020-07-21

### Changed
- The interface to interact with labels has changed. A new, improved interface is now in place to make it easier to work with CDF labels. The new interface behaves this way:
  ```python
  # crate label definition(s)
  client.labels.create(LabelDefinition(external_id="PUMP", name="Pump", description="Pump equipment"))
  # ... or multiple
  client.labels.create([LabelDefinition(external_id="PUMP"), LabelDefinition(external_id="VALVE")])

  # list label definitions
  label_definitions = client.labels.list(name="Pump")

  # delete label definitions
  client.labels.delete("PUMP")
  # ... or multiple
  client.labels.delete(["PUMP", "VALVE"])

  # create an asset with label
  asset = Asset(name="my_pump", labels=[Label(external_id="PUMP")])
  client.assets.create(assets)

  # filter assets by labels
  my_label_filter = LabelFilter(contains_all=["PUMP", "VERIFIED"])
  asset_list = client.assets.list(labels=my_label_filter)

  # attach/detach labels to/from assets
  my_update = AssetUpdate(id=1).labels.add(["PUMP"]).labels.remove(["VALVE"])
  res = client.assets.update(my_update)
  ```

### Fixed
- Fixed bug where `_call_` in SequencesAPI (`client.sequences`) was incorrectly returning a `GET` method instead of `POST`.

## [1.8.1] - 2020-07-07
### Changed
- For 3d mappings delete, only use node_id and asset_id pairs in delete request to avoid potential bad request.
- Support attaching/detaching multiple labels on assets in a single method

## [1.8.0] - 2020-06-30
### Added
- Synthetic timeseries endpoint for DatapointsApi
- Labels endpoint support
- Assets labelling support
- Support for unique value aggregation for events.

### Changed
- When `debug=true`, redirects are shown more clearly.

## [1.7.0] - 2020-06-03
### Fixed
- datasetId is kept as an integer in dataframes.

### Changed
- Internal list of retryable endpoints was changed to a class variable so it can be modified.

## [1.6.0] - 2020-04-28
### Added
- Support events filtering by ongoing events (events without `end_time` defined)
- Support events filtering by active timerange of event
- Support files metadata filtering by `asset_external_ids`
- Aggregation endpoint for Assets, DataSets, Events, Files, Sequences and TimeSeries API

## [1.5.2] - 2020-04-02
### Added
- Support for security categories on file methods

## [1.5.1] - 2020-04-01
### Added
- Support for security categories on files
- active_at_time on relationships

### Fixed
- No longer retry calls to /files/initupload
- Retry retryable POST endpoints in datasets API

## [1.5.0] - 2020-03-12
### Added
- DataSets API and support for this in assets, events, time series, files and sequences.
- .asset helper function on time series.
- asset external id filter on time series.

## [1.4.13] - 2020-03-03
### Added
- Relationship list supports multiple sources, targets, relationship types and datasets.

## [1.4.12] - 2020-03-02

### Fixed
- Fixed a bug in file uploads where fields other than name were not being passed to uploaded directories.

## [1.4.11] - 2020-02-21

### Changed
- Datapoint insertion changed to be less memory intensive.

### Fixed
- Fixed a bug where add service account to group expected items in response.
- Jupyter notebook output and non-camel cased to_pandas uses nullable int fields instead of float for relevant fields.

## [1.4.10] - 2020-01-27
### Added
- Support for the error field for synthetic time series query in the experimental client.
- Support for retrieving data from multiple sequences at once.

## [1.4.9] - 2020-01-08

### Fixed
- Fixed a bug where datapoints `retrieve` could return less than limit even if there were more datapoints.
- Fixed an issue where `insert_dataframe` would give an error with older pandas versions.

## [1.4.8] - 2019-12-19

### Added
- Support for `ignore_unknown_ids` on time series `retrieve_multiple`, `delete` and datapoints `retrieve` and `latest` and related endpoints.
- Support for asset subtree filters on files, sequences, and time series.
- Support for parent external id filters on assets.
- Synthetic datapoints retrieve has additional functions including variable replacement and sympy support.

### Changed
- Synthetic datapoints now return errors in the `.error` field, in the jupyter output, and optionally in pandas dataframes if `include_errors` is set.

## [1.4.7] - 2019-12-05

### Added
- Support for synthetic time series queries in the experimental client.
- parent external id filter added for assets.

### Fixed
- startTime in event dataframes is now a nullable int dtype, consistent with endTime.

## [1.4.6] - 2019-12-02

### Fixed
- Fixed notebook output for Asset, Datapoint and Raw.

## [1.4.5] - 2019-12-02

### Changed

- The ModelHostingAPI now calls Model Hosting endpoints in playground instead of 0.6.

## [1.4.4] - 2019-11-29

### Added
 - Option to turn off version checking from CogniteClient constructor

### Changed
- In sequences create, the column definitions object accepts both camelCased and snake_cased keys.
- Retry 429 on all endpoints

### Fixed
- Fixed notebook output for DatapointsList

## [1.4.3] - 2019-11-27
### Fixed
- In Jupyter notebooks, the output from built-in list types is no longer camel cased.

## [1.4.2] - 2019-11-27

### Changed
- In the 3D API, the call and list methods now include all models by default instead of only unpublished ones.
- In Jupyter notebooks, the output from built-in types is no longer camel cased.

### Added
- Support for filtering events by asset subtree ids.

## [1.4.1] - 2019-11-18

### Added
- Support for filtering events by asset external id.
- query parameter on asset search.
- `ignore_unknown_ids` parameter on asset and events method `delete` and `retrieve_multiple`.

## [1.4.0] - 2019-11-14

### Changed
- In the ModelHostingAPI, models, versions and schedules are now referenced by name instead of id. The ids are no longer available.
- In the ModelHostingAPI, functions related to model versions are moved from the ModelsAPI to the new ModelVersionsAPI.
- In the ModelHostingAPI, the model names must be unique. Also, the version names and schedule names must be unique per model.
- Default value for `limit` in search method is now 100 instead of None to clarify api default behaviour when no limit is passed.

## [1.3.4] - 2019-11-07

### Changed
- Error 500's are no longer retried by default, only HTTP 429, 502, 503, 504 are.
- Optimized HTTP calls by caching user agent.
- Relationship filtering is now integrated into `list` instead of `search`.
- Sequences `insert_dataframe` parameter `external_id_headers` documentation updated.
- Type hints for several objects formerly `Dict[str, Any]` improved along with introducing matching dict derived classes.

### Fixed
- `source_created_time` and `source_modified_time` on files now displayed as time fields.
- Fixed pagination for `include_outside_points` and other edge cases in datapoints.
- Fixed a bug where `insert_dataframe` with strings caused a numpy error.

### Added
- Relationships can now have sequences as source or target.

## [1.3.3] - 2019-10-21

### Changed
- Datapoints insert dataframe function will check for infinity values.
- Allow for multiple calls to .add / .remove in object updates such as metadata, without later calls overwriting former.
- List time series now ignores the include_metadata parameter.

### Added
- Advanced list endpoint is used for listing time series, adding several new filters and partitions.

## [1.3.2] - 2019-10-16

### Added
- Datapoints objects now store is_string, is_step and unit to allow for better interpretation of the data.
- Sorting when listing events
- Added a search function in the relationships API.

### Changed
- `list` and `__call__` methods for files now support list parameters for `root_ids`, `root_external_ids`.
- retrieve_dataframe with `complete` using Datapoints fields instead of retrieving time series metadata.

### Fixed
- Fixed chunking logic in list_generator to always return last partial chunk.
- Fixed an error on missing target/source in relationships.

## [1.3.1] - 2019-10-09
### Fixed
- Fixed support for totalVariation aggregate completion.
- Changed conversion of raw RowList to pandas DataFrame to handle missing values (in columns) across the rows. This also fixes the bug where one-off values would be distributed to all rows in the DataFrame (unknown bug).

## [1.3.0] - 2019-10-03
### Changed
- Sequences officially released and no longer considered experimental.
- Sequences data insert no longer takes a default value for columns.

## [1.2.1] - 2019-10-01
### Fixed
- Tokens are sent with the correct "Authorization" header instead of "Authentication".

## [1.2.0] - 2019-10-01
### Added
- Support for authenticating with bearer tokens. Can now supply a jwt or jwt-factory to CogniteClient. This token will override any api-key which has been set.

## [1.1.12] - 2019-10-01
### Fixed
- Fixed a bug in time series pagination where getting 100k datapoints could cause a missing id error when using include_outside_points.
- SequencesData `to_pandas` no longer returns NaN on integer zero columns.
- Fixed a bug where the JSON encoder would throw circular reference errors on unknown data types, including numpy floats.

## [1.1.11] - 2019-09-23
### Fixed
- Fix testing.CogniteClientMock so it is possible to get attributes on child which have not been explicitly in the CogniteClientMock constructor

## [1.1.10] - 2019-09-23
### Fixed
- Fix testing.CogniteClientMock so it is possible to get child mock not explicitly defined

### Added
- `list` and `__call__` methods for events now support list parameters for `root_asset_ids`, `root_asset_external_ids`.

## [1.1.9] - 2019-09-20
### Changed
- Renamed testing.mock_cognite_client to testing.monkeypatch_cognite_client

### Added
- testing.CogniteClientMock object

## [1.1.8] - 2019-09-19
### Added
- Support for aggregated properties of assets.
- `Asset` and `AssetList` classes now have a `sequences` function which retrieves related sequences.
- Support for partitioned listing of assets and events.

### Changed
- `list` and `__call__` methods for assets now support list parameters for `root_ids`, `root_external_ids`.
- Sequences API no longer supports column ids, all relevant functions have been changed to only use external ids.

### Fixed
- Fixed a bug in time series pagination where getting 100k dense datapoints would cause a missing id error.
- Sequences retrieve functions fixed to match API change, to single item per retrieve.
- Sequences retrieve/insert functions fixed to match API change to take lists of external ids.

## [1.1.7] - 2019-09-13
### Fixed
- `testing.mock_cognite_client()` so that it still accepts arguments after exiting from mock context.

## [1.1.6] - 2019-09-12
### Fixed
- `testing.mock_cognite_client()` so that the mocked CogniteClient may accept arguments.

## [1.1.5] - 2019-09-12
### Added
- Method `files.download_to_path` for streaming a file to a specific path

## [1.1.4] - 2019-09-12
### Added
- `root_asset_ids` parameter for time series list.

### Changed
- Formatted output in jupyter notebooks for `SequenceData`.
- `retrieve_latest` function in theDatapoints API extended to support more than 100 items.
- Log requests at DEBUG level instead of INFO.

## [1.1.3] - 2019-09-05
### Changed
- Disabled automatic handling of cookies on the requests session objects

### Fixed
- `to_pandas` method on CogniteResource in the case of objects without metadata

## [1.1.2] - 2019-08-28
### Added
- `limit` parameter on sequence data retrieval.
- Support for relationships exposed through experimental client.
- `end` parameter of sequence.data retrieval and range delete accepts -1 to indicate last index of sequence.

### Changed
- Output in jupyter notebooks is now pandas-like by default, instead of outputting long json strings.

### Fixed
- id parameters and timestamps now accept any integer type including numpy.int64, so values from dataframes can be passed directly.
- Compatibility fix for renaming of sequences cursor and start/end parameters in the API.

## [1.1.1] - 2019-08-23
### Added
- `complete` parameter on `datapoints.retrieve_dataframe`, used for forward-filling/interpolating intervals with missing data.
- `include_aggregate_name` option on `datapoints.retrieve_dataframe` and `DatapointsList.to_pandas`, used for removing the `|<aggregate-name>` postfix on dataframe column headers.
- datapoints.retrieve_dataframe_dict function, which returns {aggregate:dataframe} without adding aggregate names to columns
- source_created_time and source_modified_time support for files

## [1.1.0] - 2019-08-21
### Added
- New method create_hierarchy() added to assets API.
- SequencesAPI.list now accepts an asset_ids parameter for searching by asset
- SequencesDataAPI.insert now accepts a SequenceData object for easier copying
- DatapointsAPI.insert now accepts a Datapoints object for easier copying
- helper method `cognite.client.testing.mock_cognite_client()` for mocking CogniteClient
- parent_id and parent_external_id to AssetUpdate class.

### Changed
- assets.create() no longer validates asset hierarchy and sorts assets before posting. This functionality has been moved to assets.create_hierarchy().
- AssetList.files() and AssetList.events() now deduplicate results while fetching related resources, significantly reducing memory load.

## [1.0.5] - 2019-08-15
### Added
- files.create() method to enable creating a file without uploading content.
- `recursive` parameter to raw.databases.delete() for recursively deleting tables.

### Changed
- Renamed .iteritems() on SequenceData to .items()
- raw.insert() now chunks raw rows into batches of 10,000 instead of 1,000

### Fixed
- Sequences queries are now retried if safe
- .update() in all APIs now accept a subclass of CogniteResourceList as input
- Sequences datapoint retrieval updated to use the new cursor feature in the API
- Json serializiation in `__str__()` of base data classes. Now handles Decimal and Number objects.
- Now possible to create asset hierarchy using parent external id when the parent is not part of the batch being inserted.
- `name` parameter of files.upload_bytes is now required, so as not to raise an exception in the underlying API.

## [1.0.4] - 2019-08-05
### Added
- Variety of useful helper functions for Sequence and SequenceData objects, including .column_ids and .column_external_ids properties, iterators and slice operators.
- Sequences insert_dataframe function.
- Sequences delete_range function.
- Support for external id column headers in datapoints.insert_dataframe()

### Changed
- Sequences data retrieval now returns a SequenceData object.
- Sequences insert takes its parameters row data first, and no longer requires columns to be passed.
- Sequences insert now accepts tuples and raw-style data input.
- Sequences create now clears invalid fields such as 'id' in columns specification, so sequences can more easily re-use existing specifications.
- Sequence data function now require column_ids or column_external_ids to be explicitly set, rather than both being passed through a single columns field

## [1.0.3] - 2019-07-26
### Fixed
- Renamed Model.schedule_data_spec to Model.data_spec so the field from the API will be included on the object.
- Handling edge case in Sequences pagination when last datapoint retrieved is at requested end
- Fixing data points retrieval when count aggregates are missing
- Displays unexpected fields on error response from API when raising CogniteAPIError

## [1.0.2] - 2019-07-22
### Added
- Support for model hosting exposed through experimental client

### Fixed
- Handling dynamic limits in Sequences API

## [1.0.1] - 2019-07-19
### Added
- Experimental client
- Support for sequences exposed through experimental client

## [1.0.0] - 2019-07-11
### Added
- Support for all endpoints in Cognite API
- Generator with hidden cursor for all resource types
- Concurrent writes for all resources
- Distribution of "core" sdk which does not depend on pandas and numpy
- Typehints for all methods
- Support for posting an entire asset hierarchy, resolving ref_id/parent_ref_id automatically
- config attribute on CogniteClient to view current configuration.

### Changed
- Renamed methods so they reflect what the method does instead of what http method is used
- Updated documentation with automatically tested examples
- Renamed `stable` namespace to `api`
- Rewrote logic for concurrent reads of datapoints
- Renamed CogniteClient parameter `num_of_workers` to `max_workers`

### Removed
- `experimental` client in order to ensure sdk stability.
