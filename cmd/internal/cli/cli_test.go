package cli

import (
	"testing"

	mqttclient "github.com/AUTOSOLN/mqtt-client"
)

func TestConnackProps(t *testing.T) {
	tests := []struct {
		name  string
		props mqttclient.Properties
		want  string
	}{
		{
			name: "none sent",
			want: " (none)",
		},
		{
			// A server that allows no session after disconnect sends 0.
			name:  "session expiry zero is shown",
			props: mqttclient.Properties{SessionExpiryIntervalFlag: true},
			want:  " session_expiry=0",
		},
		{
			name:  "session expiry without flag is absent",
			props: mqttclient.Properties{SessionExpiryInterval: 300},
			want:  " (none)",
		},
		{
			name: "authentication data never shown",
			props: mqttclient.Properties{
				AuthenticationMethod: "SCRAM-SHA-1",
				AuthenticationData:   []byte("s3cret"),
			},
			want: ` auth_method="SCRAM-SHA-1"`,
		},
		{
			name: "all in spec order",
			props: mqttclient.Properties{
				SessionExpiryInterval:     120,
				SessionExpiryIntervalFlag: true,
				ReceiveMaximum:            1024,
				MaximumQos:                1,
				MaximumQosFlag:            true,
				RetainAvailable:           0,
				RetainAvailableFlag:       true,
				MaximumPacketSize:         65536,
				AssignedClientID:          "auto-1",
				TopicAliasMaximum:         10,
				ReasonString:              "ok",
				User: []mqttclient.UserProperty{
					{Key: "region", Val: "west"},
					{Key: "region", Val: "east"},
				},
				WildcardSubAvailable:     0,
				WildcardSubAvailableFlag: true,
				SubIDAvailable:           1,
				SubIDAvailableFlag:       true,
				SharedSubAvailable:       0,
				SharedSubAvailableFlag:   true,
				ServerKeepAlive:          30,
				ServerKeepAliveFlag:      true,
				ResponseInfo:             "resp/",
				ServerReference:          "other:1883",
				AuthenticationMethod:     "SCRAM-SHA-1",
			},
			want: ` session_expiry=120 receive_max=1024 max_qos=1 retain_available=0` +
				` max_packet=65536 assigned_id="auto-1" topic_alias_max=10 reason_string="ok"` +
				` user["region"]="west" user["region"]="east"` +
				` wildcard_sub_available=0 sub_id_available=1 shared_sub_available=0` +
				` server_keepalive=30 response_info="resp/" server_reference="other:1883"` +
				` auth_method="SCRAM-SHA-1"`,
		},
	}
	for _, tt := range tests {
		if got := ConnackProps(&tt.props); got != tt.want {
			t.Errorf("%s: ConnackProps() = %q, want %q", tt.name, got, tt.want)
		}
	}
}

func TestNegotiated(t *testing.T) {
	requests300 := &mqttclient.Properties{SessionExpiryInterval: 300, SessionExpiryIntervalFlag: true}
	tests := []struct {
		name  string
		srv   mqttclient.Server
		props mqttclient.Properties
		want  string
	}{
		{
			name: "server accepts both",
			srv:  mqttclient.Server{KeepAlive: 60, ConnectProperties: requests300},
			want: " session_expiry=300 (requested, accepted) keepalive=60 (requested, accepted)",
		},
		{
			name: "server overrides both",
			srv:  mqttclient.Server{KeepAlive: 60, ConnectProperties: requests300},
			props: mqttclient.Properties{
				SessionExpiryInterval: 120, SessionExpiryIntervalFlag: true,
				ServerKeepAlive: 30, ServerKeepAliveFlag: true,
			},
			want: " session_expiry=120 (server, requested 300) keepalive=30 (server, requested 60)",
		},
		{
			// Zero values from the server are real overrides, not absent ones.
			name: "server sets zero",
			srv:  mqttclient.Server{KeepAlive: 60, ConnectProperties: requests300},
			props: mqttclient.Properties{
				SessionExpiryIntervalFlag: true,
				ServerKeepAliveFlag:       true,
			},
			want: " session_expiry=0 (server, requested 300) keepalive=0 (server, requested 60)",
		},
		{
			name: "no session expiry requested",
			srv:  mqttclient.Server{KeepAlive: 60},
			want: " session_expiry=0 (requested, accepted) keepalive=60 (requested, accepted)",
		},
		{
			name: "session expiry value without flag is not requested",
			srv: mqttclient.Server{
				KeepAlive:         60,
				ConnectProperties: &mqttclient.Properties{SessionExpiryInterval: 300},
			},
			want: " session_expiry=0 (requested, accepted) keepalive=60 (requested, accepted)",
		},
	}
	for _, tt := range tests {
		if got := Negotiated(&tt.srv, &tt.props); got != tt.want {
			t.Errorf("%s: Negotiated() = %q, want %q", tt.name, got, tt.want)
		}
	}
}
