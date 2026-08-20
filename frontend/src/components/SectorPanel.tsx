import type { SectorInfo } from "../api/client";

interface Props {
  sectors: SectorInfo[];
  selectedSymbol: string | null;
  onSelectSymbol: (symbol: string) => void;
}

export function SectorPanel({ sectors, selectedSymbol, onSelectSymbol }: Props) {
  return (
    <div>
      {sectors.map((s) => (
        <div key={s.sector} className="sector-group">
          <div className="sector-group-title">{s.sector.replace("_", " ")}</div>
          <div className="symbol-chip-row">
            {s.symbols.map((symbol) => (
              <button
                key={symbol}
                onClick={() => onSelectSymbol(symbol)}
                className={`symbol-chip${symbol === selectedSymbol ? " symbol-chip-active" : ""}`}
              >
                {symbol}
              </button>
            ))}
          </div>
        </div>
      ))}
    </div>
  );
}
