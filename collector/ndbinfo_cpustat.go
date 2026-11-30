// Copyright 2019 The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Scrape `ndbinfo.cpustat_1sec`
//
// Ported from https://github.com/logicalclocks/mysqld_exporter (branch ndb, RONDB-926).
// Metric names follow this fork's mysql_ndbinfo_* convention instead of the original ndb_ndbinfo_*.

package collector

import (
	"context"
	"database/sql"
	"log/slog"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

// Each data node keeps up to 20 one-second samples per thread in cpustat_1sec, so every
// percentage is an average over roughly the last 20 seconds: a 15 s scrape interval misses nothing.
// A ratio is NULL when no time has elapsed yet (thread just started); those values are skipped.
const ndbinfoCpustatQuery = `
	SELECT cp.node_id, cp.thr_no, threads.thread_name,
		SUM(cp.exec_time) * 100 / SUM(cp.elapsed_time) AS exec_perc,
		SUM(cp.sleep_time) * 100 / SUM(cp.elapsed_time) AS sleep_perc,
		SUM(cp.send_time) * 100 / SUM(cp.elapsed_time) AS send_perc,
		SUM(cp.spin_time) * 100 / SUM(cp.elapsed_time) AS spin_perc
	FROM ndbinfo.cpustat_1sec AS cp, ndbinfo.threads
	WHERE cp.node_id = threads.node_id AND cp.thr_no = threads.thr_no
	GROUP BY cp.node_id, threads.thread_name, cp.thr_no;
	`

var (
	ndbinfoCpustatLabels = []string{"nodeID", "threadNO", "threadName"}

	ndbinfoCpustatExecPercDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, ndbinfo, "cpustat_exec_percentage"),
		"Percentage of time the thread spent executing, for each thread on each node",
		ndbinfoCpustatLabels, nil,
	)

	ndbinfoCpustatSleepPercDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, ndbinfo, "cpustat_sleep_percentage"),
		"Percentage of time the thread spent sleeping, for each thread on each node",
		ndbinfoCpustatLabels, nil,
	)

	ndbinfoCpustatSendPercDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, ndbinfo, "cpustat_send_percentage"),
		"Percentage of time the thread spent sending, for each thread on each node",
		ndbinfoCpustatLabels, nil,
	)

	ndbinfoCpustatSpinPercDesc = prometheus.NewDesc(
		prometheus.BuildFQName(namespace, ndbinfo, "cpustat_spin_percentage"),
		"Percentage of time the thread spent spinning, for each thread on each node",
		ndbinfoCpustatLabels, nil,
	)
)

// ScrapeNdbinfoCpustat collects for `ndbinfo.cpustat_1sec`
type ScrapeNdbinfoCpustat struct{}

// Name of the Scraper. Should be unique.
func (ScrapeNdbinfoCpustat) Name() string {
	return "ndbinfo.cpustat"
}

// Help describes the role of the Scraper
func (ScrapeNdbinfoCpustat) Help() string {
	return "Collect metrics from ndbinfo.cpustat_1sec"
}

// Version of MySQL from which scraper is available
func (ScrapeNdbinfoCpustat) Version() float64 {
	return 8.0
}

// Scrape collects data from database connection and sends it over channel as prometheus metric
func (ScrapeNdbinfoCpustat) Scrape(ctx context.Context, instance *instance, ch chan<- prometheus.Metric, logger *slog.Logger) error {
	db := instance.getDB()
	ndbinfoCpustatRows, err := db.QueryContext(ctx, ndbinfoCpustatQuery)
	if err != nil {
		logger.Error("Error querying ndbinfo.cpustat_1sec", "err", err)
		return err
	}
	defer ndbinfoCpustatRows.Close()

	var (
		nodeID, threadNO                        uint64
		threadName                              string
		execPerc, sleepPerc, sendPerc, spinPerc sql.NullFloat64
	)

	for ndbinfoCpustatRows.Next() {
		if err := ndbinfoCpustatRows.Scan(
			&nodeID, &threadNO, &threadName, &execPerc, &sleepPerc, &sendPerc, &spinPerc); err != nil {
			return err
		}

		labels := []string{strconv.FormatUint(nodeID, 10), strconv.FormatUint(threadNO, 10), threadName}
		for _, m := range []struct {
			desc  *prometheus.Desc
			value sql.NullFloat64
		}{
			{ndbinfoCpustatExecPercDesc, execPerc},
			{ndbinfoCpustatSleepPercDesc, sleepPerc},
			{ndbinfoCpustatSendPercDesc, sendPerc},
			{ndbinfoCpustatSpinPercDesc, spinPerc},
		} {
			if !m.value.Valid {
				continue
			}
			ch <- prometheus.MustNewConstMetric(m.desc, prometheus.GaugeValue, m.value.Float64, labels...)
		}
	}
	return ndbinfoCpustatRows.Err()
}

// check interface
var _ Scraper = ScrapeNdbinfoCpustat{}
