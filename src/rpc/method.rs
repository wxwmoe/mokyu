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


}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wire_numbers_cover_all_endpoints_and_stream_shapes() {
        for number in 1..=u16::MAX {
            if let Ok(method) = NodeMethod::try_from(i32::from(number)) {
                assert!(method.streaming().is_some());
            }
        }
        assert_eq!(NodeMethod::from_path("/mokyu.node.v1.NodeSessions/NodeSession"), Some(NodeMethod::NodeSessionsNodeSession));
        assert_eq!(NodeMethod::Unspecified.streaming(), None);
    }
}
