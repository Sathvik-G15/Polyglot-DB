package com.polyglotdb.grpc;

import com.polyglotdb.KVStore;
import com.google.protobuf.ByteString;
import io.grpc.stub.StreamObserver;

public class KVStoreServiceImpl extends KVStoreGrpc.KVStoreImplBase {

    private final KVStore kvStore;

    public KVStoreServiceImpl(KVStore kvStore) {
        this.kvStore = kvStore;
    }

    @Override
    public void put(PutRequest request,
                    StreamObserver<PutResponse> responseObserver) {
        try {
            kvStore.put(request.getKey(), request.getValue().toByteArray());
            responseObserver.onNext(
                PutResponse.newBuilder().setSuccess(true).build()
            );
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onNext(
                PutResponse.newBuilder()
                    .setSuccess(false)
                    .setError(e.getMessage())
                    .build()
            );
            responseObserver.onCompleted();
        }
    }

    @Override
    public void get(GetRequest request,
                    StreamObserver<GetResponse> responseObserver) {
        try {
            byte[] value = kvStore.get(request.getKey());
            if (value != null) {
                responseObserver.onNext(
                    GetResponse.newBuilder()
                        .setFound(true)
                        .setValue(ByteString.copyFrom(value))
                        .build()
                );
            } else {
                responseObserver.onNext(
                    GetResponse.newBuilder()
                        .setFound(false)
                        .build()
                );
            }
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onError(
                io.grpc.Status.INTERNAL
                    .withDescription(e.getMessage())
                    .asRuntimeException()
            );
        }
    }

    @Override
    public void delete(DeleteRequest request,
                       StreamObserver<DeleteResponse> responseObserver) {
        try {
            kvStore.delete(request.getKey());
            responseObserver.onNext(
                DeleteResponse.newBuilder().setSuccess(true).build()
            );
            responseObserver.onCompleted();
        } catch (Exception e) {
            responseObserver.onNext(
                DeleteResponse.newBuilder().setSuccess(false).build()
            );
            responseObserver.onCompleted();
        }
    }
}