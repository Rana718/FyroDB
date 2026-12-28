pub(crate) mod codec;
mod health;
mod manager;
mod peer;
mod requests;
mod topology;

pub use codec::{Frame, FrameCodec, MessageType, ProtocolError};
pub use health::{PeerHealthSnapshot, PeerState};
pub(crate) use manager::ask_to_take_over;
pub use manager::{
   PeerManager, PeerRequestError, PeerSendError, ReplicationSendError, start_health_monitor,
   start_peer_manager, start_replication,
};
pub use peer::PeerConnection;
pub use requests::{RequestError, RequestRegistry};
pub use topology::{TopologyCodecError, decode_topology, encode_topology};
