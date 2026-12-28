package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"redcyberfox/agent/internal/eventqueue"
	"redcyberfox/agent/internal/forwarder"
	"redcyberfox/agent/internal/otsensor"
	"redcyberfox/agent/internal/storage"
	"redcyberfox/pkg/events"
)

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func main() {
	sensorID := getenv("OTSENSOR_ID", "otsensor-01")
	tenantID := getenv("OTSENSOR_TENANT_ID", "ot-tenant")
	siteID := getenv("OTSENSOR_SITE_ID", "ot-site")
	dataDir := getenv("OTSENSOR_DATA_DIR", "./sensor_data")
	zeekLog := getenv("OTSENSOR_ZEEK_LOG", "./sensor/output/live/zeek/conn.log")
	zeekModbusLog := getenv("OTSENSOR_ZEEK_MODBUS_LOG", "./sensor/output/live/zeek/modbus.log")
	suriLog := getenv("OTSENSOR_SURICATA_LOG", "./sensor/output/live/suricata/eve.json")
	ingestURL := os.Getenv("OTSENSOR_INGEST_URL")

	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatalf("mkdir dataDir: %v", err)
	}
	store := storage.NewSQLiteStorage(filepath.Join(dataDir, "sensor.db"), sensorID, 50*1024*1024)
	if err := store.Init(context.Background()); err != nil {
		log.Fatalf("store.Init: %v", err)
	}
	defer store.Close()

	q := eventqueue.New(200)
	metrics := &otsensor.SensorMetrics{QueueCapacity: 200}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	if ingestURL != "" {
		fwd, err := forwarder.NewForwarderWithTLS(ingestURL, tenantID, store, forwarder.TLSConfig{
			CertFile: os.Getenv("OTSENSOR_TLS_CERT_FILE"),
			KeyFile:  os.Getenv("OTSENSOR_TLS_KEY_FILE"),
			CAFile:   os.Getenv("OTSENSOR_TLS_CA_FILE"),
		})
		if err != nil {
			log.Fatalf("NewForwarderWithTLS: %v", err)
		}
		go fwd.Start(ctx)
	}

	go func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if cp, err := otsensor.StreamLogOnce(zeekLog, filepath.Join(dataDir, "zeek.cp.json"), "zeek", sensorID, tenantID, siteID, func(ev events.CanonicalEvent) error {
					if err := store.Store(ctx, &ev); err != nil {
						metrics.SQLitePersistErrors.Add(1)
						return err
					}
					metrics.SQLitePersistOK.Add(1)
					_ = q.Enqueue(ctx, &ev)
					return nil
				}); err == nil {
					metrics.ZeekOffset.Store(cp.Offset)
					metrics.ZeekRejected.Store(cp.Rejected)
				}
				if cp, err := otsensor.StreamLogOnce(zeekModbusLog, filepath.Join(dataDir, "zeek_modbus.cp.json"), "zeek_modbus", sensorID, tenantID, siteID, func(ev events.CanonicalEvent) error {
					if err := store.Store(ctx, &ev); err != nil {
						metrics.SQLitePersistErrors.Add(1)
						return err
					}
					metrics.SQLitePersistOK.Add(1)
					_ = q.Enqueue(ctx, &ev)
					return nil
				}); err == nil {
					metrics.ZeekRejected.Add(cp.Rejected)
				}
				if cp, err := otsensor.StreamLogOnce(suriLog, filepath.Join(dataDir, "suricata.cp.json"), "suricata", sensorID, tenantID, siteID, func(ev events.CanonicalEvent) error {
					if err := store.Store(ctx, &ev); err != nil {
						metrics.SQLitePersistErrors.Add(1)
						return err
					}
					metrics.SQLitePersistOK.Add(1)
					_ = q.Enqueue(ctx, &ev)
					return nil
				}); err == nil {
					metrics.SuricataOffset.Store(cp.Offset)
					metrics.SuricataRejected.Store(cp.Rejected)
				}
			}
		}
	}()

	log.Printf("otsensor %s started (zeek=%s, suricata=%s, ingest=%s)", sensorID, zeekLog, suriLog, ingestURL)
	<-ctx.Done()
	log.Printf("otsensor %s shutting down (metrics=%+v)", sensorID, metrics.Snapshot())
}
