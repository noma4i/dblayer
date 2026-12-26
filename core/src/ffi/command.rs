use super::receipt::{WireOperationReceipt};
use super::upload_wire::WireUploadRequest;
use super::{Database, DbError};
use crate::schema::Partition;

/// The media file of a command and the declared upload action that sends it.
#[derive(Clone, Debug, uniffi::Record)]
pub struct CommandUpload {
    pub action: String,
    pub request: WireUploadRequest,
}

/// A command: the row is written locally at once and the library queues and sends it, also after the network returned or the app restarted.
/// A model sends through its `create` operation, and a media upload goes through a declared upload action.
#[derive(Clone, Debug, uniffi::Record)]
pub struct CommandRequest {
    /// The session epoch the caller was admitted in. A command for an epoch that has gone is refused.
    pub epoch: u64,
    pub model: String,
    pub values_json: String,
    pub args_json: String,
    /// Set for a media upload.
    pub upload: Option<CommandUpload>,
}

/// The error of a call that finds the database closed.
pub(super) fn closed() -> DbError { super::cause_error(&super::EndCause::Closed) }

fn refused(model: &str) -> DbError { DbError::Invalid { detail: format!("{model} declares no create operation and no declared upload action for this command") } }

impl Database {
    /// Reads the local database after admission in the caller's epoch.
    pub(super) async fn read_in_epoch<T: Send + 'static>(&self, epoch: u64, read: impl FnOnce(&Database) -> Result<T, DbError> + Send + 'static) -> Result<T, DbError> {
        self.read_scoped(epoch, false, read).await
    }

    /// Admission before the lookup. With `needs_login` it is decided again before the answer leaves.
    pub(super) async fn read_scoped<T: Send + 'static>(&self, epoch: u64, needs_login: bool, read: impl FnOnce(&Database) -> Result<T, DbError> + Send + 'static) -> Result<T, DbError> {
        let kept = crate::runtime::hold_until_woken(self.life.launch());
        let this = self.clone();
        let value = match self.read_access(epoch, needs_login) {
            Ok(()) => {
                let found = super::database::blocking(move || read(&this)).await;
                if needs_login { self.read_access(epoch, true).and(found) } else { found }
            }
            Err(refusal) => Err(refusal),
        };
        crate::runtime::release_holds();
        drop(kept);
        value
    }

    fn admit_command(&self, request: &CommandRequest) -> Result<(), DbError> {
        let spec = self.db.spec(&request.model)?;
        let allowed = match &request.upload {
            Some(upload) => spec.upload_action(&upload.action).is_some(),
            None => spec.actions.iter().any(|action| action.name == "create"),
        };
        if allowed { Ok(()) } else { Err(refused(&request.model)) }
    }

    /// Whether the epoch is still the one the receipt belongs to.
    pub(super) fn admission_end(&self, epoch: u64) -> Option<super::EndCause> {
        use crate::owners::life::CallVerdict;
        match self.life.verdict(epoch) {
            CallVerdict::Pass => None,
            CallVerdict::Closed => Some(super::EndCause::Closed),
            CallVerdict::Refuse(crate::owners::calls::CallError::Storage) => Some(super::EndCause::Storage { error: "the database could not save its state".into() }),
            CallVerdict::Refuse(_) => Some(super::EndCause::SessionEnded),
        }
    }

    /// A call that holds no future: refused when the epoch of the caller is not current.
    pub(super) fn admit_now(&self, epoch: u64) -> Result<(), DbError> {
        self.account_call(epoch)
    }

    /// The rule for a call of account data: `Closed` after the close, `NoSession` when the epoch of the caller is not the current one or a database with a session has none.
    pub(super) fn account_call(&self, epoch: u64) -> Result<(), DbError> {
        self.read_access(epoch, false)
    }

    /// The rule of a write that names `model`, decided before any lookup: a restricted local model also needs a login this database can verify.
    pub(super) fn write_call(&self, epoch: u64, model: &str) -> Result<(), DbError> {
        self.read_access(epoch, self.needs_login(model))
    }

    /// Whether the declaration restricts a local model to a login. A login proves no row ownership and no subject authorization.
    pub(super) fn needs_login(&self, model: &str) -> bool {
        self.db.spec(model).is_ok_and(|spec| spec.is_local() && matches!(spec.partition, Some(Partition::Account | Partition::Subject)))
    }

    /// The refusal of a call, from the one admission decision of `Life`.
    pub(super) fn read_access(&self, epoch: u64, needs_login: bool) -> Result<(), DbError> {
        use crate::owners::life::CallVerdict;
        match self.life.login_verdict(epoch, needs_login) {
            CallVerdict::Pass => Ok(()),
            CallVerdict::Closed => Err(closed()),
            CallVerdict::Refuse(crate::owners::calls::CallError::Storage) => Err(DbError::Storage { detail: "the database could not save its state".into() }),
            CallVerdict::Refuse(_) => Err(DbError::NoSession { detail: "the database has no session in this epoch".into() }),
        }
    }

}

#[uniffi::export]
impl Database {
    /// Writes the row locally in the epoch of the caller and queues it for the server. The SQL commit is refused when the epoch moved or the database closed before it.
    pub async fn send(&self, request: CommandRequest) -> Result<WireOperationReceipt, DbError> { let this_db = self.clone(); super::database::on_core(self.scope(), async move {
        this_db.write_call(request.epoch, &request.model)?;
        this_db.admit_command(&request)?;
        this_db.mutation_needs_transport(&request.model, request.upload.as_ref().map_or("create", |upload| upload.action.as_str()))?;
        if request.upload.is_none() {
            return this_db.create_row(request.epoch, request.model, request.values_json, request.args_json).await;
        }
        this_db.send_upload(request).await
    }).await? }
}
