use std::{fmt, marker::PhantomData, sync::Arc};

use idr_ebr::EbrGuard;
use parking_lot::Mutex;
use slotmap::{Key, SlotMap, new_key_type};
use smallvec::SmallVec;
use tokio::sync::Notify;

use crate::{
    Addr, address_book::AddressBook, envelope::Envelope, errors::RequestError, message::AnyMessage,
    tracing::TraceId,
};

// === RequestId ===

new_key_type! {
    pub struct RequestId;
}

impl RequestId {
    #[doc(hidden)]
    #[inline]
    pub fn to_ffi(self) -> u64 {
        self.data().as_ffi()
    }

    #[doc(hidden)]
    #[inline]
    pub fn from_ffi(id: u64) -> Self {
        slotmap::KeyData::from_ffi(id).into()
    }

    #[doc(hidden)]
    #[inline]
    pub fn is_null(&self) -> bool {
        Key::is_null(self)
    }
}

// === RequestTable ===

pub(crate) struct RequestTable {
    owner: Addr,
    notifier: Notify,
    requests: Mutex<SlotMap<RequestId, RequestData>>,
}

assert_impl_all!(RequestTable: Sync);

type Responses = SmallVec<[Result<Envelope, RequestError>; 1]>;

#[derive(Default)]
struct RequestData {
    remainder: usize,
    responses: Responses,
    collect_all: bool,
}

impl RequestData {
    /// Returns `true` if the request is done.
    fn push(&mut self, response: Result<Envelope, RequestError>) -> bool {
        self.remainder -= 1;

        if self.collect_all {
            self.responses.push(response);
            return self.remainder == 0;
        }

        // `Any` request contains at most one related response.
        debug_assert!(self.responses.len() <= 1);

        let is_ok = response.is_ok();

        if self.responses.is_empty() {
            self.responses.push(response);
        }
        // Priority: `Ok(_)` > `Err(Ignored)` > `Err(Failed)`
        else if response.is_ok() {
            debug_assert!(self.responses[0].is_err());
            self.responses[0] = response;
        } else if let Err(RequestError::Ignored) = response {
            debug_assert!(self.responses[0].is_err());
            self.responses[0] = response;
        }

        // Received `Ok`, so prevent further responses.
        if is_ok {
            self.remainder = 0;
        }

        self.remainder == 0
    }
}

impl RequestTable {
    pub(crate) fn new(owner: Addr) -> Self {
        Self {
            owner,
            notifier: Notify::new(),
            requests: Mutex::new(SlotMap::default()),
        }
    }

    pub(crate) fn new_request(
        &self,
        book: AddressBook,
        trace_id: TraceId,
        collect_all: bool,
    ) -> (PendingRequest<'_>, ResponseToken) {
        let request_id = self.requests.lock().insert(RequestData {
            remainder: 1,
            responses: Responses::new(),
            collect_all,
        });
        let pending = PendingRequest {
            table: self,
            id: Some(request_id),
        };
        let token = ResponseToken::new(self.owner, request_id, trace_id, book);
        (pending, token)
    }

    async fn wait(&self, request_id: RequestId) -> Responses {
        loop {
            let waiting = self.notifier.notified();

            {
                let mut requests = self.requests.lock();
                let request = requests.get(request_id).expect("unknown request");

                if request.remainder == 0 {
                    break requests.remove(request_id).expect("under lock").responses;
                }
            }

            waiting.await;
        }
    }

    pub(crate) fn resolve(
        &self,
        mut token: ResponseToken,
        response: Result<Envelope, RequestError>,
    ) {
        // Do nothing for forgotten tokens.
        let data = ward!(token.data.take());
        let mut requests = self.requests.lock();

        // The requester may have stopped waiting or already collected an Any response.
        let request = ward!(requests.get_mut(data.request_id));

        // Extra responses (in `any` case).
        if request.remainder == 0 {
            // TODO: move to `ResponseToken` to avoid sending extra responses over network.
            debug_assert!(!request.collect_all);
            return;
        }

        if request.push(response) {
            // Waking a task can drop another pending request on this actor.
            drop(requests);
            // Actors can perform multiple requests in parallel using different
            // wakers, so we should wake all possible wakers up.
            self.notifier.notify_waiters();
        }
    }
}

/// Owns the request slot across both dispatch and response collection.
#[must_use]
pub(crate) struct PendingRequest<'a> {
    table: &'a RequestTable,
    id: Option<RequestId>,
}

impl PendingRequest<'_> {
    pub(crate) async fn wait(mut self) -> Responses {
        let responses = self.table.wait(self.id.unwrap()).await;
        self.id = None;
        responses
    }
}

impl Drop for PendingRequest<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            // A response's destructor can re-enter this table.
            let removed = self.table.requests.lock().remove(id);
            drop(removed);
        }
    }
}

// === ResponseToken ===

#[must_use]
pub struct ResponseToken<T = AnyMessage> {
    /// `None` if forgotten.
    data: Option<Arc<ResponseTokenData>>,
    received: bool,
    marker: PhantomData<T>,
}

struct ResponseTokenData {
    sender: Addr,
    request_id: RequestId,
    trace_id: TraceId,
    book: AddressBook,
}

impl ResponseToken {
    #[doc(hidden)]
    #[inline]
    pub fn new(sender: Addr, request_id: RequestId, trace_id: TraceId, book: AddressBook) -> Self {
        debug_assert!(!sender.is_null());
        debug_assert!(!request_id.is_null());

        Self {
            data: Some(Arc::new(ResponseTokenData {
                sender,
                request_id,
                trace_id,
                book,
            })),
            received: false,
            marker: PhantomData,
        }
    }

    /// # Panics
    /// If the token is forgotten.
    #[doc(hidden)]
    #[inline]
    pub fn trace_id(&self) -> TraceId {
        self.data.as_ref().map(|data| data.trace_id).unwrap()
    }

    /// # Panics
    /// If the token is forgotten.
    #[doc(hidden)]
    #[inline]
    pub fn sender(&self) -> Addr {
        self.data.as_ref().map(|data| data.sender).unwrap()
    }

    /// # Panics
    /// If the token is forgotten.
    #[doc(hidden)]
    #[inline]
    pub fn request_id(&self) -> RequestId {
        self.data.as_ref().map(|data| data.request_id).unwrap()
    }

    /// # Panics
    /// If the token is forgotten.
    #[doc(hidden)]
    #[inline]
    pub fn is_last(&self) -> bool {
        self.data.as_ref().map(Arc::strong_count).unwrap() <= 1
    }

    #[doc(hidden)]
    #[inline]
    pub fn into_received<T>(mut self) -> ResponseToken<T> {
        ResponseToken {
            data: self.data.take(),
            received: true,
            marker: PhantomData,
        }
    }

    #[doc(hidden)]
    #[inline]
    pub fn duplicate(&self) -> Self {
        Self {
            data: self.do_duplicate(),
            received: self.received,
            marker: PhantomData,
        }
    }

    #[doc(hidden)]
    #[inline]
    pub fn forget(mut self) {
        self.data = None;
    }

    fn do_duplicate(&self) -> Option<Arc<ResponseTokenData>> {
        let data = self.data.as_ref()?;

        if data.sender.is_local() {
            let guard = EbrGuard::new();
            let object = data.book.get(data.sender, &guard)?;
            let actor = object.as_actor()?;
            let mut requests = actor.request_table().requests.lock();
            // A queued envelope still needs its sender and id after cancellation.
            if let Some(request) = requests.get_mut(data.request_id)
                && request.remainder != 0
            {
                request.remainder += 1;
            }
        }

        Some(data.clone())
    }
}

impl<R> ResponseToken<R> {
    #[doc(hidden)]
    #[inline]
    pub fn forgotten() -> Self {
        Self {
            data: None,
            received: false,
            marker: PhantomData,
        }
    }

    pub(crate) fn into_untyped(mut self) -> ResponseToken {
        ResponseToken {
            data: self.data.take(),
            received: self.received,
            marker: PhantomData,
        }
    }

    #[doc(hidden)]
    #[inline]
    pub fn is_forgotten(&self) -> bool {
        self.data.is_none()
    }
}

impl<T> Drop for ResponseToken<T> {
    #[inline]
    fn drop(&mut self) {
        // Do nothing for forgotten tokens.
        let data = ward!(self.data.take());
        let book = data.book.clone();
        let guard = EbrGuard::new();
        let object = ward!(book.get(data.sender, &guard));
        let this = ResponseToken {
            data: Some(data),
            received: self.received,
            marker: PhantomData,
        };
        let err = if self.received {
            RequestError::Ignored
        } else {
            RequestError::Failed
        };

        object.respond(this, Err(err));
    }
}

impl<T> fmt::Debug for ResponseToken<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResponseToken").finish()
    }
}

#[cfg(test)]
mod cancellation {
    use std::sync::Arc;

    use futures::{FutureExt, poll};

    use crate::{Context, Envelope, Topology, errors::TryRecvError, init, message, msg};

    #[message(ret = Arc<u32>)]
    struct Query;

    fn respond(ctx: &Context, envelope: Envelope, value: Arc<u32>) {
        msg!(match envelope {
            (Query, token) => ctx.respond(token, value),
            _ => panic!("expected Query"),
        });
    }

    #[tokio::test]
    async fn test_cancel_during_send() {
        init::do_start(Topology::empty(), false, |mut ctx, topology| async move {
            let addr = ctx.addr();
            let owner = topology.book.get_owned(addr).unwrap();
            let table = owner.as_actor().unwrap().request_table();
            ctx.set_mailbox_capacity(0);

            let mut any = Box::pin(ctx.request_to(addr, Query).resolve());
            let mut all = Box::pin(ctx.request_to(addr, Query).all().resolve());
            assert!(poll!(&mut any).is_pending());
            assert!(poll!(&mut all).is_pending());
            assert_eq!(table.requests.lock().len(), 2);
            drop(any);
            drop(all);
            assert!(table.requests.lock().is_empty());
            assert!(matches!(ctx.try_recv().await, Err(TryRecvError::Empty)));
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_cancel_while_waiting() {
        init::do_start(Topology::empty(), false, |mut ctx, topology| async move {
            let addr = ctx.addr();
            let owner = topology.book.get_owned(addr).unwrap();
            let table = owner.as_actor().unwrap().request_table();
            let sender = ctx.pruned();
            let mut first = Box::pin(sender.request_to(addr, Query).resolve());
            assert!(poll!(&mut first).is_pending());
            let late = ctx.try_recv().await.unwrap();
            drop(first);
            assert!(table.requests.lock().is_empty());

            let mut next = Box::pin(sender.request_to(addr, Query).resolve());
            assert!(poll!(&mut next).is_pending());
            let fresh = ctx.try_recv().await.unwrap();
            let copy = late.duplicate();
            assert_eq!(copy.sender(), addr);
            assert_eq!(copy.request_id(), late.request_id());
            assert_ne!(late.request_id(), fresh.request_id());
            respond(&ctx, late, Arc::new(1));
            drop(copy);
            assert!(poll!(&mut next).is_pending());
            respond(&ctx, fresh.duplicate(), Arc::new(2));
            let extra = fresh.duplicate();
            assert_eq!(*next.now_or_never().unwrap().unwrap(), 2);
            drop(extra);
            assert!(table.requests.lock().is_empty());
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn test_cancel_before_collecting_responses() {
        init::do_start(Topology::empty(), false, |mut ctx, topology| async move {
            let addr = ctx.addr();
            let owner = topology.book.get_owned(addr).unwrap();
            let table = owner.as_actor().unwrap().request_table();
            let sender = ctx.pruned();
            let mut all = Box::pin(sender.request_to(addr, Query).all().resolve());
            assert!(poll!(&mut all).is_pending());
            let late = ctx.try_recv().await.unwrap();
            let value = Arc::new(1);
            respond(&ctx, late.duplicate(), value.clone());
            assert!(poll!(&mut all).is_pending());
            assert_eq!(Arc::strong_count(&value), 2);
            drop(all);
            assert_eq!(Arc::strong_count(&value), 1);
            assert!(table.requests.lock().is_empty());

            let mut any = Box::pin(sender.request_to(addr, Query).resolve());
            assert!(poll!(&mut any).is_pending());
            let fresh = ctx.try_recv().await.unwrap();
            respond(&ctx, late, value.clone());
            assert!(poll!(&mut any).is_pending());
            respond(&ctx, fresh, value.clone());
            assert_eq!(Arc::strong_count(&value), 2);
            drop(any);
            assert_eq!(Arc::strong_count(&value), 1);
            assert!(table.requests.lock().is_empty());
        })
        .await
        .unwrap();
    }
}

#[cfg(test)]
#[cfg(TODO)]
mod tests {
    use super::*;

    use std::sync::Arc;

    use crate::{actor::ActorMeta, assert_msg_eq, envelope::MessageKind, message, scope::Scope};

    #[message]
    #[derive(PartialEq)]
    struct Num(u32);

    fn envelope(addr: Addr, request_id: RequestId, num: Num) -> Envelope {
        Scope::test(
            addr,
            Arc::new(ActorMeta {
                group: "test".into(),
                key: String::new(),
            }),
        )
        .sync_within(|| {
            Envelope::new(
                num,
                MessageKind::Response {
                    sender: addr,
                    request_id,
                },
            )
            .upcast()
        })
    }

    #[tokio::test]
    async fn one_request_one_response() {
        let addr = Addr::from_bits(1);
        let table = Arc::new(RequestTable::new(addr));
        let book = AddressBook::new();

        for _ in 0..3 {
            let token = table.new_request(book.clone(), true);
            let request_id = token.request_id();

            let table1 = table.clone();
            tokio::spawn(async move {
                table1.resolve(token, Ok(envelope(addr, request_id, Num(42))));
            });

            let mut data = table.wait(request_id).await;

            assert_eq!(data.len(), 1);
            assert_msg_eq!(data.pop().unwrap().unwrap(), Num(42));
        }
    }

    async fn one_request_many_response(collect_all: bool, ignore: bool) {
        let addr = Addr::from_bits(1);
        let table = Arc::new(RequestTable::new(addr));
        let token = table.new_request(AddressBook::new(), collect_all);
        let request_id = token.request_id();

        let n = 5;
        for i in 1..n {
            let table1 = table.clone();
            let token = table.clone_token(&token).unwrap();
            assert_eq!(token.request_id, request_id);
            tokio::spawn(async move {
                if !ignore {
                    table1.resolve(request_id, Ok(envelope(addr, request_id, Num(i))));
                } else {
                    // TODO: test a real `Drop`.
                    table1.resolve(request_id, Err(RequestError::Ignored));
                }
            });
        }

        if !ignore {
            table.resolve(request_id, Ok(envelope(addr, request_id, Num(0))));
        } else {
            // TODO: test a real `Drop`.
            table.resolve(request_id, Err(RequestError::Ignored));
        }

        let mut data = table.wait(request_id).await;

        let expected_len = if ignore {
            0
        } else if collect_all {
            n as usize
        } else {
            1
        };
        assert_eq!(data.len(), expected_len);

        for (i, response) in data.drain(..).enumerate() {
            if ignore {
                assert!(response.is_err());
            } else {
                assert_msg_eq!(response.unwrap(), Num(i as u32));
            }
        }
    }

    #[tokio::test]
    async fn one_request_many_response_all() {
        one_request_many_response(true, false).await;
    }

    #[tokio::test]
    async fn one_request_many_response_all_ignored() {
        one_request_many_response(false, true).await;
    }

    #[tokio::test]
    async fn one_request_many_response_any() {
        one_request_many_response(false, false).await;
    }

    #[tokio::test]
    async fn one_request_many_response_any_ignored() {
        one_request_many_response(false, true).await;
    }

    // TODO: check many requests.
    // TODO: check `Drop`.

    #[tokio::test]
    async fn late_resolve() {
        let addr = Addr::from_bits(1);
        let table = Arc::new(RequestTable::new(addr));
        let book = AddressBook::new();

        let token = table.new_request(book.clone(), false);
        let _token1 = table.clone_token(&token).unwrap();
        let request_id = token.request_id;

        let table1 = table.clone();
        tokio::spawn(async move {
            table1.resolve(request_id, Ok(envelope(addr, request_id, Num(42))));
        });

        let _data = table.wait(request_id).await;
        table.resolve(request_id, Ok(envelope(addr, request_id, Num(43))));
    }
}
