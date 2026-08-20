import { forwardRef, useEffect, useImperativeHandle, useRef } from "react";
import {
  createChart,
  CandlestickSeries,
  LineSeries,
  AreaSeries,
  HistogramSeries,
  LineStyle,
  type IChartApi,
  type ISeriesApi,
  type IPriceLine,
  type UTCTimestamp,
} from "lightweight-charts";
import type { Bar, PredictionItem } from "../api/client";
import type { RealtimeBar, RealtimePrediction } from "../hooks/useRealtimeStream";

interface Props {
  initialBars: Bar[];
}

export interface CandlestickChartHandle {
  updateBar: (bar: RealtimeBar) => void;
  setGhostData: (predictions: PredictionItem[]) => void;
  updatePrediction: (pred: RealtimePrediction) => void;
}

interface GhostPoint {
  p10: number;
  p50: number;
  p90: number;
  predictedClass: "up" | "flat" | "down";
}

function toChartTime(iso: string): UTCTimestamp {
  return Math.floor(new Date(iso).getTime() / 1000) as UTCTimestamp;
}

// Phai khop mau nen cua .panel (index.css --bg-panel) - dai du doan duoc ve bang
// "meo" 2 area series chong nhau: area tren (p90) to mau, area duoi (p10) "xoa"
// lai bang dung mau nen nay, chi con lo ra dung phan giua p10-p90 nhu 1 dai mo.
const GHOST_PANEL_BG = "#171a23";

// Mau dai du doan doi theo huong AI du doan (tang/giam/di ngang) - dung chung
// mau voi nen/wick cua nen that (#26a69a tang, #ef5350 giam) de nhat quan.
const GHOST_CLASS_COLORS: Record<"up" | "flat" | "down", { band: string; line: string }> = {
  up: { band: "rgba(38, 166, 154, 0.22)", line: "rgba(38, 166, 154, 0.9)" },
  down: { band: "rgba(239, 83, 80, 0.22)", line: "rgba(239, 83, 80, 0.9)" },
  flat: { band: "rgba(255, 193, 7, 0.22)", line: "rgba(255, 193, 7, 0.9)" },
};

export const CandlestickChart = forwardRef<CandlestickChartHandle, Props>(function CandlestickChart(
  { initialBars },
  ref
) {
  const containerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const seriesRef = useRef<ISeriesApi<"Candlestick"> | null>(null);
  const volumeSeriesRef = useRef<ISeriesApi<"Histogram"> | null>(null);
  const refPriceLineRef = useRef<IPriceLine | null>(null); // duong tham chieu = gia mo cua phien dang xem
  const ghostP50Ref = useRef<ISeriesApi<"Line"> | null>(null);
  const ghostBandUpperRef = useRef<ISeriesApi<"Area"> | null>(null); // p90 - to mau dai du doan
  const ghostBandLowerRef = useRef<ISeriesApi<"Area"> | null>(null); // p10 - "xoa" ve mau nen, tao dai
  // du doan la "mo" (ghost) - bien mat khi bar that ve dung thoi diem do (xoa khoi map + ve lai)
  const ghostPoints = useRef<Map<UTCTimestamp, GhostPoint>>(new Map());
  // chan bar cu hon diem da ve (vd WS con phat lai lich su cu trong luc REST da tai du lieu moi nhat)
  // - update() cua lightweight-charts gia dinh thoi gian tang dan, truyen lui se lam sai gia hien thi.
  const lastPlottedTime = useRef<UTCTimestamp>(0 as UTCTimestamp);

  const refreshGhostSeries = () => {
    const entries = Array.from(ghostPoints.current.entries()).sort((a, b) => a[0] - b[0]);
    ghostBandUpperRef.current?.setData(entries.map(([time, p]) => ({ time, value: p.p90 })));
    ghostBandLowerRef.current?.setData(entries.map(([time, p]) => ({ time, value: p.p10 })));
    ghostP50Ref.current?.setData(entries.map(([time, p]) => ({ time, value: p.p50 })));

    // Mau dai/duong doi theo huong du doan MOI NHAT (diem xa nhat ve thoi gian) -
    // day la du doan "hien hanh" nguoi dung quan tam nhat luc nay.
    const latestClass = entries.length > 0 ? entries[entries.length - 1][1].predictedClass : "flat";
    const colors = GHOST_CLASS_COLORS[latestClass] ?? GHOST_CLASS_COLORS.flat;
    ghostBandUpperRef.current?.applyOptions({ topColor: colors.band, bottomColor: colors.band, lineColor: colors.line });
    ghostP50Ref.current?.applyOptions({ color: colors.line });
  };

  useEffect(() => {
    if (!containerRef.current) return;

    const chart = createChart(containerRef.current, {
      width: containerRef.current.clientWidth,
      height: 400,
      layout: { background: { color: "transparent" }, textColor: "#ccc" },
      grid: {
        vertLines: { color: "rgba(128,128,128,0.15)" },
        horzLines: { color: "rgba(128,128,128,0.15)" },
      },
      timeScale: { timeVisible: true },
    });
    const series = chart.addSeries(CandlestickSeries, {
      upColor: "#26a69a",
      downColor: "#ef5350",
      borderVisible: false,
      wickUpColor: "#26a69a",
      wickDownColor: "#ef5350",
    });
    // Panel khoi luong o day chart (nhu DNSE) - dung price scale RIENG ("volume"),
    // gioi han scaleMargins de chi chiem ~20% chieu cao duoi cung, khong de len nen gia.
    const volumeSeries = chart.addSeries(HistogramSeries, {
      priceFormat: { type: "volume" },
      priceScaleId: "volume",
      lastValueVisible: false,
      priceLineVisible: false,
    });
    chart.priceScale("volume").applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });

    // Dai du doan dang area mo (p10-p90) + duong p50 net dut noi bat o giua.
    // Ky thuat: ve area p90 to mau roi ve area p10 "xoa" lai bang mau nen ben tren -
    // phan con lo ra chinh la dai gia tri giua p10 va p90 (lightweight-charts khong
    // co san "band giua 2 duong" nen day la cach pho bien de mo phong hieu ung do).
    const ghostBandUpper = chart.addSeries(AreaSeries, {
      lineColor: GHOST_CLASS_COLORS.flat.line,
      lineWidth: 1,
      topColor: GHOST_CLASS_COLORS.flat.band,
      bottomColor: GHOST_CLASS_COLORS.flat.band,
      lastValueVisible: false,
      priceLineVisible: false,
      crosshairMarkerVisible: false,
    });
    const ghostBandLower = chart.addSeries(AreaSeries, {
      lineColor: "transparent",
      lineWidth: 1,
      topColor: GHOST_PANEL_BG,
      bottomColor: GHOST_PANEL_BG,
      lastValueVisible: false,
      priceLineVisible: false,
      crosshairMarkerVisible: false,
    });
    const ghostP50 = chart.addSeries(LineSeries, {
      color: "#ffc107",
      lineWidth: 2,
      lineStyle: 2,
      lastValueVisible: false,
      priceLineVisible: false,
      crosshairMarkerVisible: false,
    });

    chartRef.current = chart;
    seriesRef.current = series;
    volumeSeriesRef.current = volumeSeries;
    ghostBandUpperRef.current = ghostBandUpper;
    ghostBandLowerRef.current = ghostBandLower;
    ghostP50Ref.current = ghostP50;

    const resizeObserver = new ResizeObserver(() => {
      if (containerRef.current) {
        chart.applyOptions({ width: containerRef.current.clientWidth });
      }
    });
    resizeObserver.observe(containerRef.current);

    return () => {
      resizeObserver.disconnect();
      chart.remove();
      chartRef.current = null;
      seriesRef.current = null;
      volumeSeriesRef.current = null;
      refPriceLineRef.current = null;
      ghostBandUpperRef.current = null;
      ghostBandLowerRef.current = null;
      ghostP50Ref.current = null;
    };
  }, []);

  useEffect(() => {
    if (!seriesRef.current) return;
    seriesRef.current.setData(
      initialBars.map((b) => ({
        time: toChartTime(b.time),
        open: b.open,
        high: b.high,
        low: b.low,
        close: b.close,
      }))
    );
    volumeSeriesRef.current?.setData(
      initialBars.map((b) => ({
        time: toChartTime(b.time),
        value: b.volume,
        color: b.close >= b.open ? "rgba(38, 166, 154, 0.5)" : "rgba(239, 83, 80, 0.5)",
      }))
    );
    lastPlottedTime.current = initialBars.length > 0 ? toChartTime(initialBars[initialBars.length - 1].time) : (0 as UTCTimestamp);

    // Duong tham chieu = gia mo cua cua phien/khung dang xem (khong phai "gia tham
    // chieu" chinh thuc theo quy dinh HOSE - chi la moc so sanh truc quan, vi chua
    // co du lieu gia dong cua phien lien truoc tu backend).
    refPriceLineRef.current && seriesRef.current.removePriceLine(refPriceLineRef.current);
    refPriceLineRef.current =
      initialBars.length > 0
        ? seriesRef.current.createPriceLine({
            price: initialBars[0].open,
            color: "rgba(200, 200, 200, 0.5)",
            lineWidth: 1,
            lineStyle: LineStyle.Dashed,
            axisLabelVisible: true,
            title: "mở",
          })
        : null;

    chartRef.current?.timeScale().fitContent();
  }, [initialBars]);

  useImperativeHandle(ref, () => ({
    updateBar(bar: RealtimeBar) {
      const time = toChartTime(bar.ts);
      if (time < lastPlottedTime.current) {
        return; // bar cu hon du lieu da hien thi - bo qua, tranh sai gia hien thi
      }
      lastPlottedTime.current = time;
      seriesRef.current?.update({
        time,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
      });
      volumeSeriesRef.current?.update({
        time,
        value: bar.volume,
        color: bar.close >= bar.open ? "rgba(38, 166, 154, 0.5)" : "rgba(239, 83, 80, 0.5)",
      });
      // bar that da ve - neu dung thoi diem nay tung co du doan mo, xoa no di
      if (ghostPoints.current.delete(time)) {
        refreshGhostSeries();
      }
    },
    setGhostData(predictions: PredictionItem[]) {
      ghostPoints.current.clear();
      for (const p of predictions) {
        ghostPoints.current.set(toChartTime(p.target_ts), {
          p10: p.predicted_price_p10,
          p50: p.predicted_price_p50,
          p90: p.predicted_price_p90,
          predictedClass: p.predicted_class,
        });
      }
      refreshGhostSeries();
      // dam bao diem du doan (thuong nam sau bar that cuoi cung) nam trong khung nhin
      chartRef.current?.timeScale().fitContent();
    },
    updatePrediction(pred: RealtimePrediction) {
      ghostPoints.current.set(toChartTime(pred.target_ts), {
        p10: pred.predicted_price_p10,
        p50: pred.predicted_price_p50,
        p90: pred.predicted_price_p90,
        predictedClass: pred.predicted_class,
      });
      refreshGhostSeries();
    },
  }));

  return <div ref={containerRef} style={{ width: "100%" }} />;
});
