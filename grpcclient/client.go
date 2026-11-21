package grpclient

import (
	"context"
	"time"

	"github.com/mdkhanga/dynago/cluster"
	pb "github.com/mdkhanga/dynago/kvmessages"
	"github.com/mdkhanga/dynago/logger"
	"github.com/mdkhanga/dynago/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	Log = logger.WithComponent("grpcclient").Log
)

// CallGrpcServer connects to the seed and keeps reconnecting until ctx is cancelled.
func CallGrpcServer(ctx context.Context, c cluster.IClusterService, myhost *string, myport *int32, seedHostport *string) error {

	for {

		if ctx.Err() != nil {
			return nil
		}

		Log.Debug().Msg(" Calling grpc server")

		conn, err := grpc.NewClient(*seedHostport, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			Log.Error().AnErr("did not connect:", err).Send()
			Log.Info().Msg("Sleep for 5 sec and try again")
			if !sleepOrDone(ctx, 5*time.Second) {
				return nil
			}
			continue
		}
		defer conn.Close()

		kvClient := pb.NewKVSeviceClient(conn)
		Log.Debug().Msg("Create KVclient")

		stream, err := kvClient.Communicate(ctx)
		if err != nil {
			Log.Error().Msg("Error getting bidirectinal strem")
			conn.Close()
			Log.Info().Msg("Sleep for 5 sec and try again")
			if !sleepOrDone(ctx, 5*time.Second) {
				return nil
			}
			continue

		}

		p := cluster.NewPeer(c, &cluster.ClientStream{Stream: stream}, false)

		host, port, _ := utils.ParseHostPort(*seedHostport)

		p.Host = &host
		p.Port = &port
		c.AddToCluster(p)
		p.Init()

		// <-stopChan
		Log.Info().Msg("Stopping message processing due to stream error")
		stream.CloseSend()
		conn.Close()
		Log.Info().Msg("Sleep for 5 sec and try again")
		if !sleepOrDone(ctx, 5*time.Second) {
			return nil
		}

	}

}

// sleepOrDone waits for d and returns true, or returns false early if ctx is cancelled.
func sleepOrDone(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}
