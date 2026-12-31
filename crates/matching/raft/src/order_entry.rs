use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::ready;
use std::sync::Arc;

use futures::stream::{self, BoxStream, FuturesUnordered};
use futures::{FutureExt, StreamExt};
use match_api::proto::order_entry_client::OrderEntryClient;
use match_api::proto::order_entry_server::OrderEntry;
use match_api::proto::order_reply::Result as Outcome;
use match_api::proto::{Failure, OrderReply, OrderRequest};
use match_api::{Executed, Wire};
use openraft::errors::ForwardToLeader;
use parking_lot::Mutex;
use tokio::sync::mpsc::{
    OwnedPermit, Sender, UnboundedReceiver, UnboundedSender, channel, unbounded_channel,
};
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::config::{Directory, NodeId, TypeConfig};
use crate::network::{GrpcRouter, Lane};

const MAX_IN_FLIGHT: usize = 8192;

type Reply = Result<OrderReply, Status>;
type Client = OrderEntryClient<Channel>;

type Permit = OwnedPermit<Reply>;

fn reply(permit: Permit, request_id: u64, result: Result<Executed, Failure>) {
    let result = Some(match result {
        Ok(executed) => Outcome::Executed(executed.encode()),
        Err(failure) => Outcome::Failed(failure.into()),
    });
    permit.send(Ok(OrderReply { request_id, result }));
}

struct Waiting {
    permit: Permit,
    sent: bool,
}

type Unanswered = Arc<Mutex<Option<HashMap<u64, Waiting>>>>;

struct Link {
    requests: UnboundedSender<OrderRequest>,
    unanswered: Unanswered,
}

impl Link {
    fn open(client: Client) -> Self {
        let (requests, queued) = unbounded_channel();
        let unanswered = Unanswered::new(Mutex::new(Some(HashMap::new())));
        tokio::spawn(forward(client, queued, unanswered.clone()));
        Self {
            requests,
            unanswered,
        }
    }

    fn send(&self, request: OrderRequest, permit: Permit) -> Result<(), Permit> {
        let mut unanswered = self.unanswered.lock();
        let Some(unanswered) = &mut *unanswered else {
            return Err(permit);
        };
        match unanswered.entry(request.request_id) {
            Entry::Occupied(_) => reply(permit, request.request_id, Err(Failure::InvalidRequest)),
            Entry::Vacant(_) if self.requests.send(request).is_err() => return Err(permit),
            Entry::Vacant(entry) => {
                entry.insert(Waiting {
                    permit,
                    sent: false,
                });
            }
        }
        Ok(())
    }
}

async fn forward(
    mut client: Client,
    mut queued: UnboundedReceiver<OrderRequest>,
    unanswered: Unanswered,
) {
    let sending = unanswered.clone();
    let requests = stream::poll_fn(move |cx| queued.poll_recv(cx));
    let requests = requests.take_while(move |r| {
        let mut unanswered = sending.lock();
        let request = unanswered.as_mut().and_then(|u| u.get_mut(&r.request_id));
        ready(request.map(|request| request.sent = true).is_some())
    });
    if let Ok(replies) = client.submit(requests).await {
        let mut replies = replies.into_inner();
        while let Ok(Some(reply)) = replies.message().await {
            let mut unanswered = unanswered.lock();
            let request = unanswered
                .as_mut()
                .and_then(|u| u.remove(&reply.request_id));
            if let Some(request) = request {
                request.permit.send(Ok(reply));
            }
        }
    }
    let unanswered = unanswered.lock().take();
    for (id, request) in unanswered.into_iter().flatten() {
        let failure = match request.sent {
            true => Failure::OutcomeUnknown,
            false => Failure::NoLeader,
        };
        reply(request.permit, id, Err(failure));
    }
}

enum Leader<T> {
    Here(T),
    There(NodeId, Client),
}

#[derive(Clone)]
pub(crate) struct OrderEntryService {
    pub directory: Directory,
    pub router: Option<GrpcRouter>,
}

impl OrderEntryService {
    fn remote<T>(&self, leader: ForwardToLeader<TypeConfig>) -> Option<Leader<T>> {
        let id = leader.leader_id?;
        let channel = self.router.as_ref()?.channel(id, Lane::Orders).ok()?;
        Some(Leader::There(id, Client::new(channel)))
    }

    async fn serve(self, mut requests: Streaming<OrderRequest>, replies: Sender<Reply>) {
        let mut links = HashMap::<NodeId, Link>::new();
        let mut running = FuturesUnordered::new();
        let mut free = None;
        loop {
            tokio::select! {
                reserved = async { replies.clone().reserve_owned().await }, if free.is_none() => {
                    let Ok(permit) = reserved else {
                        return;
                    };
                    free = Some(permit);
                }
                request = requests.message(), if free.is_some() => {
                    let (Ok(Some(request)), Some(permit)) = (request, free.take()) else {
                        break;
                    };
                    let request_id = request.request_id;
                    match self.enqueue(&request) {
                        Ok(Leader::Here(result)) => running.push(result.map(move |r| reply(permit, request_id, r))),
                        Ok(Leader::There(id, client)) => {
                            let open = || Link::open(client.clone());
                            let link = links.entry(id).or_insert_with(open);
                            if let Err(permit) = link.send(request, permit) {
                                *link = open();
                                if let Err(permit) = link.send(request, permit) {
                                    reply(permit, request_id, Err(Failure::NoLeader));
                                }
                            }
                        }
                        Err(failure) => reply(permit, request_id, Err(failure)),
                    }
                }
                Some(()) = running.next() => {}
            }
        }
        drop(links);
        while running.next().await.is_some() {}
    }

    fn enqueue(
        &self,
        request: &OrderRequest,
    ) -> Result<Leader<impl Future<Output = Result<Executed, Failure>> + use<>>, Failure> {
        let contract_id = request.contract_id;
        let group_id = {
            let contracts = self.directory.contracts.read();
            let served = contracts.get(&contract_id).filter(|c| c.listed);
            served.ok_or(Failure::ContractNotListed)?.sm.group_id()
        };
        let forward = {
            let groups = self.directory.groups.read();
            let group = groups.get(&group_id).ok_or(Failure::NoLeader)?;
            match group.raft.as_leader() {
                Ok(_) => {
                    let command = Wire::decode(request.command);
                    let command = command.ok_or(Failure::InvalidRequest)?;
                    let queued =
                        group
                            .batcher
                            .enqueue(contract_id, command, request.risk_revision)?;
                    return Ok(Leader::Here(queued));
                }
                Err(forward) => forward,
            }
        };
        self.remote(forward).ok_or(Failure::NoLeader)
    }
}

#[tonic::async_trait]
impl OrderEntry for OrderEntryService {
    type SubmitStream = BoxStream<'static, Reply>;

    async fn submit(
        &self,
        requests: Request<Streaming<OrderRequest>>,
    ) -> Result<Response<Self::SubmitStream>, Status> {
        let (replies, mut ready) = channel(MAX_IN_FLIGHT);
        tokio::spawn(self.clone().serve(requests.into_inner(), replies));
        let ready = stream::poll_fn(move |cx| ready.poll_recv(cx));
        Ok(Response::new(ready.boxed()))
    }
}
