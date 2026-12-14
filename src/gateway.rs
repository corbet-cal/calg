//! The contract's gateway slot (`g`), implemented by the service. The contract carries no winner for the first
//! run, so a call through this trait lets our side win conflicts; the page names the winner.

use call::Result;
use call::convention::agent::Context;
use call::convention::external::External;
use call::id::{ActivityId, ConnectionId, PairId, PersonId, PreviewId};
use call::slots::g::{
    Activity, Candidate, Connection, Direction, Gateway, Limit, Pair, Preview, Provider,
};

use crate::engine::Engine;
use crate::service::{Service, Wiring};

fn r<T>(v: std::result::Result<T, crate::service::SvcError>) -> Result<T> {
    v.map_err(|e| e.refusal)
}

impl<E: Engine, W: Wiring> Gateway for Service<E, W> {
    async fn connections(&self, person: &PersonId) -> Result<Vec<Connection>> {
        Ok(self
            .record()
            .connections(person)
            .await?
            .iter()
            .map(|c| c.contract())
            .collect())
    }

    async fn pairs(&self, person: &PersonId) -> Result<Vec<Pair>> {
        Ok(self
            .record()
            .pairs(person)
            .await?
            .iter()
            .map(|p| p.contract())
            .collect())
    }

    async fn propose(
        &self,
        cx: &Context,
        person: &PersonId,
        provider: Provider,
        login: &str,
        credential: Option<External>,
        candidates: Vec<Candidate>,
    ) -> Result<Connection> {
        r(Service::propose(self, cx, person, provider, login, credential, candidates).await)
    }

    async fn confirm(&self, cx: &Context, connection: &ConnectionId) -> Result<Preview> {
        r(Service::confirm(self, cx, connection).await)
    }

    async fn execute(&self, cx: &Context, preview: &PreviewId) -> Result<Vec<Activity>> {
        r(Service::execute(self, cx, preview).await)
    }

    async fn stop(&self, cx: &Context, connection: &ConnectionId) -> Result<Connection> {
        Ok(r(Service::stop(self, cx, None, connection).await)?.contract())
    }

    async fn stop_all(&self, cx: &Context, person: &PersonId) -> Result<Vec<Connection>> {
        Ok(r(Service::stop_all(self, cx, person).await)?
            .iter()
            .map(|c| c.contract())
            .collect())
    }

    async fn resume(&self, cx: &Context, connection: &ConnectionId) -> Result<Preview> {
        r(Service::resume(self, cx, connection).await)
    }

    async fn tick(&self, cx: &Context, pair: &PairId, direction: Direction) -> Result<Pair> {
        Ok(r(Service::tick(self, cx, None, pair, direction).await)?.contract())
    }

    async fn run(&self, cx: &Context, connection: &ConnectionId) -> Result<Vec<Activity>> {
        let done = r(self.run_now(cx, connection).await)?;
        Ok(done.rows.iter().filter_map(|a| a.contract()).collect())
    }

    async fn activity(
        &self,
        person: &PersonId,
        after: Option<&ActivityId>,
        limit: usize,
    ) -> Result<Vec<Activity>> {
        let rows = r(Service::activity(self, person, after, limit, true).await)?;
        Ok(rows.iter().filter_map(|a| a.contract()).collect())
    }

    async fn limit(&self, person: &PersonId) -> Result<Limit> {
        let (removals, _) = self.record().limit(person).await?;
        Ok(Limit { removals })
    }

    async fn set_limit(&self, _cx: &Context, person: &PersonId, limit: Limit) -> Result<()> {
        self.record()
            .set_limit(person, limit.removals, None)
            .await?;
        Ok(())
    }
}
