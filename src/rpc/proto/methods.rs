use prost_build::{Service, ServiceGenerator};
use std::fmt::Write;

pub(super) struct Generator {
    protobuf: Box<dyn ServiceGenerator>,
    services: Vec<Service>,
}

impl Generator {
    pub(super) fn new() -> Self {
        Self {
            protobuf: tonic_prost_build::configure().service_generator(),
            services: Vec::new(),
        }
    }
}

impl ServiceGenerator for Generator {
    fn generate(&mut self, service: Service, code: &mut String) {
        self.services.push(service.clone());
        self.protobuf.generate(service, code);
    }

    fn finalize(&mut self, code: &mut String) {
        self.protobuf.finalize(code);
    }

    fn finalize_package(&mut self, package: &str, code: &mut String) {
        self.protobuf.finalize_package(package, code);
        let mut paths = String::new();
        let mut streams = String::new();
        let mut unary = String::new();
        for service in self.services.drain(..) {
            for method in service.methods {
                let name = format!("Self::{}{}", service.proto_name, method.proto_name);
                let path = format!("/{package}.{}/{}", service.proto_name, method.proto_name);
                if matches!(
                    service.proto_name.as_str(),
                    "NodeControl"
                        | "NodeReads"
                        | "NodeWrites"
                        | "NodeObjects"
                        | "NodeMultipart"
                        | "NodeWork"
                        | "NodeStorage"
                        | "StorageControl"
                ) {
                    assert!(!method.client_streaming && !method.server_streaming);
                    writeln!(
                        unary,
                        "crate::rpc::wire::NodeMethod::{}{} => $invoke!({}),",
                        service.proto_name, method.proto_name, method.name
                    )
                    .unwrap();
                }
                writeln!(paths, "{path:?} => Some({name}),").unwrap();
                writeln!(
                    streams,
                    "{name} => Some(({}, {})),",
                    method.client_streaming, method.server_streaming
                )
                .unwrap();
            }
        }
        write!(
            code,
            "macro_rules! dispatch_control_unary {{
                 ($method:expr, $invoke:ident) => {{ match $method {{ {unary} _ => Err(tonic::Status::unimplemented(\"unknown control method\")) }} }}
             }}
             pub(crate) use dispatch_control_unary;
             impl NodeMethod {{
                 pub(crate) fn from_path(path: &str) -> Option<Self> {{
                     match path {{ {paths} _ => None }}
                 }}
                 pub(crate) fn streaming(self) -> Option<(bool, bool)> {{
                     match self {{ {streams} Self::Unspecified => None }}
                 }}
             }}"
        )
        .unwrap();
    }
}
