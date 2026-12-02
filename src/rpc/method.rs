use super::wire::NodeMethod;

impl NodeMethod {
    pub(crate) fn input_limit(self) -> usize {
        match self {
            Self::NodeWritesPrepareRaw => crate::model::node_raw::PREPARE_LIMIT,
            Self::NodeMultipartBeginComplete => crate::model::node_complete::REQUEST_LIMIT,
            Self::NodeObjectsChangeObjects => crate::model::node_object::REQUEST_LIMIT,
            Self::NodeWorkExchange => crate::model::node_pack::RESULT_LIMIT,
            Self::NodeControlReportNode => super::REPORT_LIMIT,
            Self::NodeControlReportObservations => super::OBSERVATION_LIMIT,
            Self::NodeSessionsNodeSession => super::SESSION_LIMIT,
            _ => super::read::REQUEST_LIMIT,
        }
    }

    pub(super) fn admits_storage(self) -> bool {
        matches!(
            self,
            Self::NodeSessionsNodeSession
                | Self::NodeControlResolvePeer
                | Self::NodeControlProbe
                | Self::NodeControlSyncNode
                | Self::NodeControlReportNode
                | Self::NodeControlCloseNode
                | Self::StorageControlAnnounce
                | Self::StorageControlSample
        )
    }

    pub(super) fn admits_relay(self) -> bool {
        matches!(
            self,
            Self::NodeSessionsNodeSession
                | Self::NodeControlResolvePeer
                | Self::NodeControlProbe
                | Self::NodeControlSyncNode
                | Self::NodeControlReportNode
                | Self::NodeControlCloseNode
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_numbers_cover_all_endpoints_and_stream_shapes() {
        let mut counts = [0u16; 14];
        let mut storage_admitted = 0;
        let mut relay_admitted = 0;
        for number in 1..=u16::MAX {
            if let Ok(method) = NodeMethod::try_from(i32::from(number)) {
                assert!(method.streaming().is_some());
                counts[usize::from(number >> 8)] += 1;
                storage_admitted += u16::from(method.admits_storage());
                relay_admitted += u16::from(method.admits_relay());
            }
        }
        assert_eq!(counts, [0, 8, 1, 8, 7, 14, 1, 11, 2, 10, 12, 3, 8, 4]);
        assert_eq!(storage_admitted, 8);
        assert_eq!(relay_admitted, 6);
        for (path, number, shape) in [
            (
                "/mokyu.node.v1.NodeWork/CheckpointUpload",
                0x0308,
                (false, false),
            ),
            ("/mokyu.node.v1.NodeControl/Probe", 0x0101, (false, false)),
            (
                "/mokyu.node.v1.NodeIdentity/Directory",
                0x0c04,
                (false, true),
            ),
            ("/mokyu.node.v1.NodeIdentity/Follow", 0x0c05, (true, true)),
            ("/mokyu.node.v1.NodeIdentity/Seed", 0x0c06, (false, false)),
            ("/mokyu.node.v1.NodeIdentity/Tunnel", 0x0c07, (true, true)),
            ("/mokyu.node.v1.NodeIdentity/Forward", 0x0c08, (true, true)),
            (
                "/mokyu.node.v1.NodeSessions/NodeSession",
                0x0201,
                (true, true),
            ),
            ("/mokyu.node.v1.StorageNode/Write", 0x0a03, (true, false)),
            (
                "/mokyu.node.v1.StorageRecovery/Inventory",
                0x0b02,
                (false, true),
            ),
        ] {
            let method = NodeMethod::from_path(path).unwrap();
            assert_eq!(method as i32, number);
            assert_eq!(method.streaming(), Some(shape));
        }
        assert_eq!(
            NodeMethod::from_path("/mokyu.node.v1.NodeControl/Read"),
            None
        );
        assert_eq!(NodeMethod::Unspecified.streaming(), None);
    }
}
