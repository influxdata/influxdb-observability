package tests

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/influxdbexporter"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/healthcheckextension"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/influxdbreceiver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/provider/envprovider"
	"go.opentelemetry.io/collector/confmap/provider/fileprovider"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/otelcol"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/service/telemetry/otelconftelemetry"
	"go.uber.org/zap"
)

func setupOtelcolInfluxDBExporter(t *testing.T) (*httptest.Server, *mockReceiverFactory, func(*testing.T), error) {
	t.Helper()

	const otelcolConfigTemplate = `
receivers:
  mock:

exporters:
  influxdb:
    endpoint: ENDPOINT_DESTINATION
    span_dimensions: SPAN_DIMENSIONS
    log_record_dimensions: LOG_RECORD_DIMENSIONS
    metrics_schema: METRICS_SCHEMA
    org: myorg
    bucket: mybucket

extensions:
  health_check:
    endpoint: ADDRESS_HEALTH_CHECK

service:
  extensions: [health_check]
  pipelines:
    metrics:
      receivers: [mock]
      exporters: [influxdb]
    logs:
      receivers: [mock]
      exporters: [influxdb]
    traces:
      receivers: [mock]
      exporters: [influxdb]
`

	mockReceiverFactory := newMockReceiverFactory()
	mockDestination := httptest.NewServer(mockReceiverFactory)
	otelcolHealthCheckAddress := fmt.Sprintf("127.0.0.1:%d", findOpenTCPPort(t))

	otelcolConfigProviderSettings := func() otelcol.ConfigProviderSettings {
		mockDestinationEndpoint := mockDestination.URL
		configString := strings.ReplaceAll(otelcolConfigTemplate, "ENDPOINT_DESTINATION", mockDestinationEndpoint)
		configString = strings.ReplaceAll(configString, "SPAN_DIMENSIONS", "\n    - service.name\n    - span.name")
		configString = strings.ReplaceAll(configString, "LOG_RECORD_DIMENSIONS", "\n    - service.name")
		configString = strings.ReplaceAll(configString, "METRICS_SCHEMA", "telegraf-prometheus-v1")
		configString = strings.ReplaceAll(configString, "ADDRESS_HEALTH_CHECK", otelcolHealthCheckAddress)
		t.Setenv("OTELCOL_TEST_CONFIG", configString)
		return otelcol.ConfigProviderSettings{
			ResolverSettings: confmap.ResolverSettings{
				URIs:              []string{"env:OTELCOL_TEST_CONFIG"},
				ProviderFactories: []confmap.ProviderFactory{envprovider.NewFactory()},
			},
		}
	}()

	receiverFactories, err := otelcol.MakeFactoryMap(mockReceiverFactory.factory())
	require.NoError(t, err)
	processorFactories, err := otelcol.MakeFactoryMap[processor.Factory]()
	require.NoError(t, err)
	exporterFactories, err := otelcol.MakeFactoryMap(influxdbexporter.NewFactory())
	require.NoError(t, err)
	extensionFactories, err := otelcol.MakeFactoryMap(healthcheckextension.NewFactory())
	require.NoError(t, err)
	appSettings := otelcol.CollectorSettings{
		Factories: func() (otelcol.Factories, error) {
			return otelcol.Factories{
				Receivers:  receiverFactories,
				Processors: processorFactories,
				Exporters:  exporterFactories,
				Extensions: extensionFactories,
				Telemetry:  otelconftelemetry.NewFactory(),
			}, nil
		},
		BuildInfo: component.BuildInfo{
			Command:     "test",
			Description: "test",
			Version:     "test",
		},
		LoggingOptions: []zap.Option{
			zap.ErrorOutput(&testingLogger{t}),
			zap.IncreaseLevel(zap.WarnLevel),
		},
		ConfigProviderSettings: otelcolConfigProviderSettings,
		SkipSettingGRPCLogger:  true,
	}
	envprovider.NewFactory()
	fileprovider.NewFactory()
	collector, err := otelcol.NewCollector(appSettings)
	require.NoError(t, err)

	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = collector.Run(context.Background())
		require.NoError(t, err)
		close(done)
	}()
	t.Cleanup(collector.Shutdown)

	go func() {
		select {
		case <-done:
			return
		case <-time.NewTimer(time.Second).C:
			t.Log("test timed out")
			t.Fail()
		}
	}()

	for { // Wait for health check to be green
		response, _ := http.Get(fmt.Sprintf("http://%s", otelcolHealthCheckAddress))
		if response != nil && response.StatusCode/100 == 2 {
			break
		}

		time.Sleep(10 * time.Millisecond)
		select {
		case <-done:
			return nil, nil, nil, runErr
		default:
		}
	}

	return mockDestination, mockReceiverFactory, func(t *testing.T) { collector.Shutdown(); <-done; assert.NoError(t, runErr) }, nil
}

var _ http.Handler = (*mockReceiverFactory)(nil)

type mockReceiverFactory struct {
	nextMetricsConsumer consumer.Metrics
	nextTracesConsumer  consumer.Traces
	nextLogsConsumer    consumer.Logs
	payloads            chan []byte
}

func newMockReceiverFactory() *mockReceiverFactory {
	return &mockReceiverFactory{
		payloads: make(chan []byte, 10),
	}
}

func (m *mockReceiverFactory) factory() receiver.Factory {
	return receiver.NewFactory(
		component.MustNewType("mock"),
		func() component.Config { return &struct{}{} },
		receiver.WithMetrics(m.createMetrics, component.StabilityLevelDevelopment),
		receiver.WithTraces(m.createTraces, component.StabilityLevelDevelopment),
		receiver.WithLogs(m.createLogs, component.StabilityLevelDevelopment),
	)
}

func (m *mockReceiverFactory) createMetrics(_ context.Context, _ receiver.Settings, _ component.Config, nextConsumer consumer.Metrics) (receiver.Metrics, error) {
	if m.nextMetricsConsumer == nil {
		m.nextMetricsConsumer = nextConsumer
	} else if m.nextMetricsConsumer != nextConsumer {
		return nil, errors.New("only one metrics consumer allowed in this mock")
	}
	return new(mockReceiver), nil
}

func (m *mockReceiverFactory) createTraces(_ context.Context, _ receiver.Settings, _ component.Config, nextConsumer consumer.Traces) (receiver.Traces, error) {
	if m.nextTracesConsumer == nil {
		m.nextTracesConsumer = nextConsumer
	} else if m.nextTracesConsumer != nextConsumer {
		return nil, errors.New("only one traces consumer allowed in this mock")
	}
	return new(mockReceiver), nil
}

func (m *mockReceiverFactory) createLogs(_ context.Context, _ receiver.Settings, _ component.Config, nextConsumer consumer.Logs) (receiver.Logs, error) {
	if m.nextLogsConsumer == nil {
		m.nextLogsConsumer = nextConsumer
	} else if m.nextLogsConsumer != nextConsumer {
		return nil, errors.New("only one logs consumer allowed in this mock")
	}
	return new(mockReceiver), nil
}

func (m *mockReceiverFactory) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	payload, err := io.ReadAll(request.Body)
	if err != nil {
		writer.WriteHeader(http.StatusBadRequest)
		_, err = writer.Write([]byte(err.Error()))
		if err != nil {
			panic(err)
		}
	}

	m.payloads <- payload
}

func (m *mockReceiverFactory) lineprotocol(t *testing.T) string {
	var gotBytes []byte
	select {
	case gotBytes = <-m.payloads:
	case <-time.NewTimer(time.Second).C:
		t.Log("test timed out")
		t.Fail()
		return ""
	}
	return string(gotBytes)
}

var (
	_ receiver.Metrics = (*mockReceiver)(nil)
	_ receiver.Traces  = (*mockReceiver)(nil)
	_ receiver.Logs    = (*mockReceiver)(nil)
)

type mockReceiver struct {
}

func (m mockReceiver) Start(ctx context.Context, host component.Host) error {
	return nil
}

func (m mockReceiver) Shutdown(ctx context.Context) error {
	return nil
}

func setupOtelcolInfluxDBReceiver(t *testing.T) (string, *mockExporterFactory) {
	t.Helper()

	const otelcolConfigTemplate = `
receivers:
  influxdb:
    endpoint: ADDRESS_INFLUXDB

exporters:
  mock:

extensions:
  health_check:
    endpoint: ADDRESS_HEALTH_CHECK

service:
  extensions: [health_check]
  pipelines:
    metrics:
      receivers: [influxdb]
      exporters: [mock]
`

	otelcolReceiverAddress := fmt.Sprintf("127.0.0.1:%d", findOpenTCPPort(t))
	otelcolHealthCheckAddress := fmt.Sprintf("127.0.0.1:%d", findOpenTCPPort(t))

	otelcolConfigProviderSettings := func() otelcol.ConfigProviderSettings {
		configString := strings.ReplaceAll(otelcolConfigTemplate, "ADDRESS_INFLUXDB", otelcolReceiverAddress)
		configString = strings.ReplaceAll(configString, "ADDRESS_HEALTH_CHECK", otelcolHealthCheckAddress)
		t.Setenv("OTELCOL_TEST_CONFIG", configString)
		return otelcol.ConfigProviderSettings{
			ResolverSettings: confmap.ResolverSettings{
				URIs:              []string{"env:OTELCOL_TEST_CONFIG"},
				ProviderFactories: []confmap.ProviderFactory{envprovider.NewFactory()},
			},
		}
	}()

	receiverFactories, err := otelcol.MakeFactoryMap(influxdbreceiver.NewFactory())
	require.NoError(t, err)
	mockExporterFactory := new(mockExporterFactory)
	exporterFactories, err := otelcol.MakeFactoryMap(mockExporterFactory.factory())
	require.NoError(t, err)
	extensionFactories, err := otelcol.MakeFactoryMap(healthcheckextension.NewFactory())
	require.NoError(t, err)
	appSettings := otelcol.CollectorSettings{
		Factories: func() (otelcol.Factories, error) {
			return otelcol.Factories{
				Receivers:  receiverFactories,
				Exporters:  exporterFactories,
				Extensions: extensionFactories,
				Telemetry:  otelconftelemetry.NewFactory(),
			}, nil
		},
		BuildInfo: component.BuildInfo{
			Command:     "test",
			Description: "test",
			Version:     "test",
		},
		LoggingOptions: []zap.Option{
			zap.ErrorOutput(&testingLogger{t}),
			zap.IncreaseLevel(zap.WarnLevel),
		},
		ConfigProviderSettings: otelcolConfigProviderSettings,
		SkipSettingGRPCLogger:  true,
	}
	collector, err := otelcol.NewCollector(appSettings)
	require.NoError(t, err)

	done := make(chan struct{})
	go func() {
		err := collector.Run(context.Background())
		assert.NoError(t, err)
		close(done)
	}()
	t.Cleanup(collector.Shutdown)

	go func() {
		select {
		case <-done:
			return
		case <-time.NewTimer(time.Second).C:
			t.Log("test timed out")
			t.Fail()
		}
	}()

	for { // Wait for health check to be green
		response, _ := http.Get(fmt.Sprintf("http://%s", otelcolHealthCheckAddress))
		if response != nil && response.StatusCode/100 == 2 {
			break
		}

		time.Sleep(10 * time.Millisecond)
		select {
		case <-done:
			return "", nil
		default:
		}
	}

	return otelcolReceiverAddress, mockExporterFactory
}

type testingLogger struct {
	tb testing.TB
}

func (w *testingLogger) Write(p []byte) (int, error) {
	w.tb.Logf("%s", bytes.TrimSpace(p))
	return len(p), nil
}

func (w testingLogger) Sync() error {
	return nil
}

type mockExporterFactory struct {
	*mockMetricsExporter
}

func (m *mockExporterFactory) factory() exporter.Factory {
	return exporter.NewFactory(
		component.MustNewType("mock"),
		func() component.Config { return &struct{}{} },
		exporter.WithMetrics(m.createMetrics, component.StabilityLevelDevelopment),
	)
}

func (m *mockExporterFactory) createMetrics(_ context.Context, _ exporter.Settings, _ component.Config) (exporter.Metrics, error) {
	if m.mockMetricsExporter == nil {
		m.mockMetricsExporter = &mockMetricsExporter{}
	}
	return m.mockMetricsExporter, nil
}

var _ exporter.Metrics = (*mockMetricsExporter)(nil)

type mockMetricsExporter struct {
	consumedMetrics pmetric.Metrics
}

func (m *mockMetricsExporter) Start(ctx context.Context, host component.Host) error {
	return nil
}

func (m *mockMetricsExporter) Shutdown(ctx context.Context) error {
	return nil
}

func (m *mockMetricsExporter) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{
		MutatesData: false,
	}
}

func (m *mockMetricsExporter) ConsumeMetrics(ctx context.Context, md pmetric.Metrics) error {
	clone := pmetric.NewMetrics()
	md.CopyTo(clone)
	m.consumedMetrics = clone
	return nil
}
