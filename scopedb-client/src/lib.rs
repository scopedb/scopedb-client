// Copyright 2024 ScopeDB, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Rustdoc resolves these references before the repository-relative Markdown defaults.
#![doc = concat!(
    "[migration-0.10]: migration/index.html#upgrade-from-09-to-010\n",
    "[migration-0.9]: migration/index.html#upgrade-from-08-to-09\n",
    "[migration-0.8]: migration/index.html#upgrade-from-07-to-08\n",
    "[migration-0.7]: migration/index.html#upgrade-from-06-to-07\n",
    "[migration-0.6]: migration/index.html#upgrade-from-05-to-06\n",
    "[migration-0.5]: migration/index.html#upgrade-from-04-to-05\n",
    "[migration-0.4]: migration/index.html#upgrade-from-03-to-04\n",
    "[examples]: https://docs.rs/crate/scopedb-client/",
    env!("CARGO_PKG_VERSION"),
    "/source/examples/README.md\n",
)]
#![doc = include_str!("../README.md")]

/// Re-exported HTTP client crate for configuring [`ClientBuilder::http_client`].
pub use reqwest;

#[cfg(doc)]
#[doc = "[write-rows]: ../index.html#write-rows\n[error-handling]: crate::Error\n"]
#[doc = "[migration-0.10]: ../migration/index.html#upgrade-from-09-to-010\n"]
#[doc = "[migration-0.9]: ../migration/index.html#upgrade-from-08-to-09\n"]
#[doc = "[migration-0.8]: ../migration/index.html#upgrade-from-07-to-08\n"]
#[doc = "[migration-0.7]: ../migration/index.html#upgrade-from-06-to-07\n"]
#[doc = "[migration-0.6]: ../migration/index.html#upgrade-from-05-to-06\n"]
#[doc = "[migration-0.5]: ../migration/index.html#upgrade-from-04-to-05\n"]
#[doc = "[migration-0.4]: ../migration/index.html#upgrade-from-03-to-04\n"]
#[doc = include_str!("../docs/http.md")]
pub mod http {}

#[cfg(doc)]
#[doc = "[migration-0.10]: #upgrade-from-09-to-010\n"]
#[doc = "[migration-0.9]: #upgrade-from-08-to-09\n"]
#[doc = "[migration-0.8]: #upgrade-from-07-to-08\n"]
#[doc = "[migration-0.7]: #upgrade-from-06-to-07\n"]
#[doc = "[migration-0.6]: #upgrade-from-05-to-06\n"]
#[doc = "[migration-0.5]: #upgrade-from-04-to-05\n"]
#[doc = "[migration-0.4]: #upgrade-from-03-to-04\n[error-handling]: crate::Error\n"]
#[doc = "[http-statements]: ../http/index.html#statements\n"]
#[doc = "[http-ingest]: ../http/index.html#table-ingest\n"]
#[doc = "[http-catalog]: ../http/index.html#declarative-catalog\n"]
#[doc = include_str!("../docs/migration-0.10.md")]
#[doc = include_str!("../docs/migration-0.9.md")]
#[doc = include_str!("../docs/migration-0.8.md")]
#[doc = include_str!("../docs/migration-0.7.md")]
#[doc = include_str!("../docs/migration-0.6.md")]
#[doc = include_str!("../docs/migration-0.5.md")]
#[doc = include_str!("../docs/migration-0.4.md")]
pub mod migration {}

mod append;
pub use self::append::AppendDeliveryOutcome;
pub use self::append::AppendFailurePolicy;

mod append_stream;
pub use self::append_stream::AppendAdmissionResult;
pub use self::append_stream::AppendBatchFailureAction;
pub use self::append_stream::AppendBatchFailureEvent;
pub use self::append_stream::AppendCircuitBreakerOptions;
pub use self::append_stream::AppendCircuitState;
pub use self::append_stream::AppendDeliveryReport;
pub use self::append_stream::AppendDroppedRows;
pub use self::append_stream::AppendLastFailure;
pub use self::append_stream::AppendStream;
pub use self::append_stream::AppendStreamBuilder;
pub use self::append_stream::AppendStreamState;
pub use self::append_stream::AppendStreamStats;
pub use self::append_stream::AppendTrySendError;

mod append_writer;
pub use self::append_writer::AppendRequestResult;
pub use self::append_writer::AppendWriteReport;
pub use self::append_writer::AppendWriter;
pub use self::append_writer::AppendWriterBuilder;

mod catalog;
pub use self::catalog::Catalog;
pub use self::catalog::CatalogColumn;
pub use self::catalog::CatalogColumnIndex;
pub use self::catalog::CatalogDatabase;
pub use self::catalog::CatalogDistinct;
pub use self::catalog::CatalogDocument;
pub use self::catalog::CatalogMutationOutcome;
pub use self::catalog::CatalogOptions;
pub use self::catalog::CatalogResource;
pub use self::catalog::CatalogResult;
pub use self::catalog::CatalogSchema;
pub use self::catalog::CatalogSearchAnalyzer;
pub use self::catalog::CatalogSnapshot;
pub use self::catalog::CatalogTable;
pub use self::catalog::CatalogView;

mod client;
pub use self::client::Client;
pub use self::client::ClientBuilder;

mod error;
pub use self::error::DiagnosticAnnotation;
pub use self::error::Error;
pub use self::error::ErrorKind;
pub use self::error::ErrorOperation;
pub use self::error::StatementTimeoutDetails;
pub use self::error::WriteErrorDetails;
pub use self::error::WriteErrorReason;

mod protocol;
pub use self::protocol::AppendErrorDetails;
pub use self::protocol::AppendOutcome;
pub use self::protocol::AppendRowsResult;
pub use self::protocol::DataType;
pub use self::protocol::StatementCancelResult;
pub use self::protocol::StatementCancelStatus;
pub use self::protocol::StatementErrorDetails;
pub use self::protocol::StatementEstimatedProgress;
pub use self::protocol::StatementProgress;
pub use self::protocol::StatementStatus;
pub use self::protocol::StatementStatusCancelled;
pub use self::protocol::StatementStatusFailed;
pub use self::protocol::StatementStatusFinished;
pub use self::protocol::StatementStatusPending;
pub use self::protocol::StatementStatusRunning;

mod result;
pub use self::result::FieldSchema;
pub use self::result::ResultObject;
pub use self::result::ResultSet;
pub use self::result::Schema;
pub use self::result::Value;

mod statement;
pub use self::statement::Statement;
pub use self::statement::StatementHandle;

mod table;
pub use self::table::Table;
pub use self::table::TableStats;
