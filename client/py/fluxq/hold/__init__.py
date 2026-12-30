"""A Hold in Python: what decides which jobs the fluxq control plane lets go.

The control plane asks one question each scheduling pass (Decide, in
proto/fluxq/hold/v1/hold.proto): given the jobs waiting and what sites offer
them, which go now, where, and for what charge. Write the answer as a function
and serve it; start the control plane with ``fluxq serve --hold grpc:HOST:PORT``.

    from fluxq.hold import serve
    from fluxq.hold.v1 import hold_pb2

    def oldest_first(request):
        return hold_pb2.DecideResponse(
            releases=[hold_pb2.Release(job=h.job) for h in request.held])

    serve(oldest_first, "127.0.0.1:50051").wait_for_termination()

Needs grpcio and protobuf (pip install fluxq-client[grpc]). The files under
v1/ are generated: `make proto` at the top of the repository.
"""
from concurrent import futures


def serve(decide, address="127.0.0.1:50051", workers=4):
    """Serve decide(DecideRequest) -> DecideResponse at address.

    Returns the started grpc server. A request that raises leaves every job
    held for that pass: the control plane releases nothing without an answer.
    The port is plain HTTP/2 with no transport security, so bind it to an
    address only the control plane can reach.
    """
    import grpc

    from .v1 import hold_pb2_grpc

    class _Hold(hold_pb2_grpc.HoldServicer):
        def Decide(self, request, context):
            return decide(request)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=workers))
    hold_pb2_grpc.add_HoldServicer_to_server(_Hold(), server)
    if server.add_insecure_port(address) == 0:
        raise OSError(f"could not listen on {address}")
    server.start()
    return server
