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

package collector

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/promslog"
	"github.com/smartystreets/goconvey/convey"
)

func TestScrapeNdbinfoCpustat(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("error opening a stub database connection: %s", err)
	}
	defer db.Close()
	inst := &instance{db: db}

	columns := []string{"node_id", "thr_no", "thread_name", "exec_perc", "sleep_perc", "send_perc", "spin_perc"}
	rows := sqlmock.NewRows(columns).
		AddRow(3, 0, "main", 13.0006, 86.5, 0.25, 0.0).
		// A thread with no elapsed time yet: every ratio is NULL and must be skipped, not reported as 0.
		AddRow(3, 1, "rep", nil, nil, nil, nil).
		AddRow(4, 2, "ldm", 8.6107, 90.0, 1.5, 0.0)
	mock.ExpectQuery(sanitizeQuery(ndbinfoCpustatQuery)).WillReturnRows(rows)

	ch := make(chan prometheus.Metric)
	go func() {
		if err = (ScrapeNdbinfoCpustat{}).Scrape(context.Background(), inst, ch, promslog.NewNopLogger()); err != nil {
			t.Errorf("error calling function on test: %s", err)
		}
		close(ch)
	}()

	mainThread := labelMap{"nodeID": "3", "threadNO": "0", "threadName": "main"}
	ldmThread := labelMap{"nodeID": "4", "threadNO": "2", "threadName": "ldm"}
	expected := []MetricResult{
		{labels: mainThread, value: 13.0006, metricType: dto.MetricType_GAUGE},
		{labels: mainThread, value: 86.5, metricType: dto.MetricType_GAUGE},
		{labels: mainThread, value: 0.25, metricType: dto.MetricType_GAUGE},
		{labels: mainThread, value: 0, metricType: dto.MetricType_GAUGE},
		{labels: ldmThread, value: 8.6107, metricType: dto.MetricType_GAUGE},
		{labels: ldmThread, value: 90, metricType: dto.MetricType_GAUGE},
		{labels: ldmThread, value: 1.5, metricType: dto.MetricType_GAUGE},
		{labels: ldmThread, value: 0, metricType: dto.MetricType_GAUGE},
	}
	convey.Convey("Metrics comparison", t, func() {
		for _, expect := range expected {
			got := readMetric(<-ch)
			convey.So(got, convey.ShouldResemble, expect)
		}
		// Nothing may be left: the NULL row produces no metric.
		_, more := <-ch
		convey.So(more, convey.ShouldBeFalse)
	})

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("there were unfulfilled exceptions: %s", err)
	}
}
