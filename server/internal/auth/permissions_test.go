package auth

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats-server/v2/server"
	natsserver "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// runOperatorServer starts a JetStream server in operator mode trusting one account with a separate signing key,
// matching the nsc layout from scripts/setup.sh, and returns an auth service that signs users for that account
func runOperatorServer(t *testing.T) (*server.Server, *NATSAuthService) {
	t.Helper()

	operatorKP, _ := nkeys.CreateOperator()
	operatorPub, _ := operatorKP.PublicKey()
	accountKP, _ := nkeys.CreateAccount()
	accountPub, _ := accountKP.PublicKey()
	signingKP, _ := nkeys.CreateAccount()
	signingPub, _ := signingKP.PublicKey()
	signingSeed, _ := signingKP.Seed()

	operatorClaims := jwt.NewOperatorClaims(operatorPub)
	operatorJWT, err := operatorClaims.Encode(operatorKP)
	if err != nil {
		t.Fatalf("failed to encode operator JWT: %v", err)
	}
	operator, err := jwt.DecodeOperatorClaims(operatorJWT)
	if err != nil {
		t.Fatalf("failed to decode operator JWT: %v", err)
	}

	accountClaims := jwt.NewAccountClaims(accountPub)
	accountClaims.SigningKeys.Add(signingPub)
	accountClaims.Limits.JetStreamLimits = jwt.JetStreamLimits{MemoryStorage: -1, DiskStorage: -1, Streams: -1, Consumer: -1}
	accountJWT, err := accountClaims.Encode(operatorKP)
	if err != nil {
		t.Fatalf("failed to encode account JWT: %v", err)
	}

	// JetStream won't start in operator mode without a system account
	systemKP, _ := nkeys.CreateAccount()
	systemPub, _ := systemKP.PublicKey()
	systemJWT, err := jwt.NewAccountClaims(systemPub).Encode(operatorKP)
	if err != nil {
		t.Fatalf("failed to encode system account JWT: %v", err)
	}

	resolver := &server.MemAccResolver{}
	for pub, accountJWT := range map[string]string{accountPub: accountJWT, systemPub: systemJWT} {
		if err := resolver.Store(pub, accountJWT); err != nil {
			t.Fatalf("failed to store account JWT: %v", err)
		}
	}

	opts := natsserver.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	opts.TrustedOperators = []*jwt.OperatorClaims{operator}
	opts.AccountResolver = resolver
	opts.SystemAccount = systemPub

	s := natsserver.RunServer(&opts)
	t.Cleanup(s.Shutdown)

	svc, err := NewNATSAuthService(string(signingSeed), accountPub)
	if err != nil {
		t.Fatalf("failed to create auth service: %v", err)
	}

	return s, svc
}

// connectAs connects with freshly generated credentials for team, using the frontend's inbox prefix
func connectAs(t *testing.T, s *server.Server, svc *NATSAuthService, team string, permErrs chan<- error) *nats.Conn {
	t.Helper()

	creds, err := svc.GenerateCredentials("test-"+team, team)
	if err != nil {
		t.Fatalf("failed to generate credentials for %q: %v", team, err)
	}

	opts := []nats.Option{
		nats.UserJWTAndSeed(creds.JWT, creds.Seed),
		nats.CustomInboxPrefix("_INBOX." + team + ".test"),
	}
	if permErrs != nil {
		opts = append(opts, nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			permErrs <- err
		}))
	}

	nc, err := nats.Connect(s.ClientURL(), opts...)
	if err != nil {
		t.Fatalf("failed to connect as %q: %v", team, err)
	}
	t.Cleanup(nc.Close)

	return nc
}

// createPushConsumer sends the same consumer create request the frontend makes through nats.ws (jsm.consumers.add)
func createPushConsumer(nc *nats.Conn, name, filter, deliver string) error {
	req, err := json.Marshal(map[string]any{
		"stream_name": "results",
		"action":      "create",
		"config": map[string]any{
			"name":            name,
			"filter_subject":  filter,
			"deliver_subject": deliver,
			"ack_policy":      "none",
		},
	})
	if err != nil {
		return err
	}

	resp, err := nc.Request("$JS.API.CONSUMER.CREATE.results."+name+"."+filter, req, 2*time.Second)
	if err != nil {
		return err
	}

	var apiResp struct {
		Error *struct {
			Description string `json:"description"`
		} `json:"error"`
	}
	if err := json.Unmarshal(resp.Data, &apiResp); err != nil {
		return err
	}
	if apiResp.Error != nil {
		return errors.New(apiResp.Error.Description)
	}

	return nil
}

func TestUserPermissions_ResultsConsumers(t *testing.T) {
	s, svc := runOperatorServer(t)

	admin := connectAs(t, s, svc, "admin", nil)
	adminJS, err := admin.JetStream()
	if err != nil {
		t.Fatalf("failed to create admin JetStream context: %v", err)
	}

	if _, err := adminJS.AddStream(&nats.StreamConfig{Name: "results", Subjects: []string{"results.>"}}); err != nil {
		t.Fatalf("failed to create results stream: %v", err)
	}
	for _, subject := range []string{"results.1.check.0", "results.2.check.0"} {
		if _, err := adminJS.Publish(subject, []byte("{}")); err != nil {
			t.Fatalf("failed to publish %q: %v", subject, err)
		}
	}
	// Stands in for another viewer's consumer whose name has leaked
	if _, err := adminJS.AddConsumer("results", &nats.ConsumerConfig{Durable: "other", AckPolicy: nats.AckExplicitPolicy}); err != nil {
		t.Fatalf("failed to create other consumer: %v", err)
	}

	permErrs := make(chan error, 10)
	team := connectAs(t, s, svc, "1", permErrs)
	teamJS, err := team.JetStream(nats.MaxWait(2 * time.Second))
	if err != nil {
		t.Fatalf("failed to create team JetStream context: %v", err)
	}

	t.Run("PushConsumerOnOwnResults", func(t *testing.T) {
		deliver := "_INBOX.1.test.deliver"
		sub, err := team.SubscribeSync(deliver)
		if err != nil {
			t.Fatalf("failed to subscribe to deliver subject: %v", err)
		}
		defer func() { _ = sub.Unsubscribe() }()

		if err := createPushConsumer(team, "team1view", "results.1.>", deliver); err != nil {
			t.Fatalf("expected team to create a push consumer on its own results: %v", err)
		}

		msg, err := sub.NextMsg(2 * time.Second)
		if err != nil {
			t.Fatalf("expected a delivered result: %v", err)
		}
		if msg.Subject != "results.1.check.0" {
			t.Errorf("expected only team 1 results, got %q", msg.Subject)
		}
	})

	t.Run("CannotFilterOtherTeam", func(t *testing.T) {
		if err := createPushConsumer(team, "team2view", "results.2.>", "_INBOX.1.test.other"); err == nil {
			t.Error("expected team to be denied a consumer filtered on another team's results")
		}
	})

	t.Run("CannotPullOtherConsumer", func(t *testing.T) {
		if _, err := team.Request("$JS.API.CONSUMER.MSG.NEXT.results.other", []byte(`{"batch":1}`), time.Second); err == nil {
			t.Error("expected team to be denied pulling from another consumer")
		}
	})

	t.Run("CannotDeleteOtherConsumer", func(t *testing.T) {
		if err := teamJS.DeleteConsumer("results", "other"); err == nil {
			t.Error("expected team to be denied deleting another consumer")
		}
		if _, err := adminJS.ConsumerInfo("results", "other"); err != nil {
			t.Errorf("expected other consumer to still exist: %v", err)
		}
	})
}
