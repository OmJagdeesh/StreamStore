import React, { useState, useEffect } from 'react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer, AreaChart, Area } from 'recharts';
import { Activity, Zap, TrendingUp } from 'lucide-react';
import './App.css';

const WS_URL = 'ws://localhost:8000/ws';

function App() {
  const [data, setData] = useState([]);
  const [isConnected, setIsConnected] = useState(false);
  const [latestStats, setLatestStats] = useState({ price: 0, volume: 0 });

  useEffect(() => {
    const ws = new WebSocket(WS_URL);

    ws.onopen = () => {
      console.log('Connected to WebSocket');
      setIsConnected(true);
    };

    ws.onmessage = (event) => {
      const parsedData = JSON.parse(event.data);
      // parsedData shape: { timestamp: "...", symbol: "btcusdt", avg_price: 65000.5, total_volume: 12.4 }
      
      const timeString = new Date(parsedData.timestamp).toLocaleTimeString();
      
      const newDataPoint = {
        time: timeString,
        price: parsedData.avg_price,
        volume: parsedData.total_volume
      };

      setLatestStats({ price: parsedData.avg_price, volume: parsedData.total_volume });

      setData(prevData => {
        const newData = [...prevData, newDataPoint];
        // Keep only last 20 data points for the chart
        if (newData.length > 20) {
          return newData.slice(newData.length - 20);
        }
        return newData;
      });
    };

    ws.onclose = () => {
      console.log('Disconnected from WebSocket');
      setIsConnected(false);
    };

    ws.onerror = (error) => {
      console.error('WebSocket error: ', error);
    };

    return () => {
      ws.close();
    };
  }, []);

  return (
    <div className="app-container">
      <header className="header glass">
        <h1><Zap className="pulse" /> StreamStore Analytics</h1>
        <p>Real-time Kafka + Spark Streaming Pipeline</p>
        <div style={{ marginTop: '1rem', fontSize: '0.875rem' }}>
          <span className={`status-indicator ${isConnected ? 'status-connected' : 'status-disconnected'}`}></span>
          {isConnected ? 'Connected to live stream' : 'Disconnected'}
        </div>
      </header>

      <div className="dashboard">
        <div className="card glass">
          <div className="card-header">
            <TrendingUp className="card-icon" /> BTC/USDT Live Price
          </div>
          
          <div className="stats-grid">
            <div className="stat-box">
              <div className="stat-label">Current Avg Price (5s)</div>
              <div className="stat-value">${latestStats.price.toLocaleString(undefined, {minimumFractionDigits: 2, maximumFractionDigits: 2})}</div>
            </div>
            <div className="stat-box">
              <div className="stat-label">Volume (5s)</div>
              <div className="stat-value">{latestStats.volume.toFixed(4)} BTC</div>
            </div>
          </div>

          <div className="chart-container">
            <ResponsiveContainer width="100%" height="100%">
              <AreaChart data={data}>
                <defs>
                  <linearGradient id="colorPrice" x1="0" y1="0" x2="0" y2="1">
                    <stop offset="5%" stopColor="#4facfe" stopOpacity={0.8}/>
                    <stop offset="95%" stopColor="#4facfe" stopOpacity={0}/>
                  </linearGradient>
                </defs>
                <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.1)" />
                <XAxis dataKey="time" stroke="#9ca3af" fontSize={12} tickMargin={10} />
                <YAxis domain={['auto', 'auto']} stroke="#9ca3af" fontSize={12} tickFormatter={(val) => `$${val.toLocaleString()}`} />
                <Tooltip 
                  contentStyle={{ backgroundColor: 'rgba(13, 17, 23, 0.9)', border: '1px solid rgba(255,255,255,0.1)', borderRadius: '8px' }}
                  itemStyle={{ color: '#fff' }}
                />
                <Area type="monotone" dataKey="price" stroke="#4facfe" fillOpacity={1} fill="url(#colorPrice)" isAnimationActive={false} />
              </AreaChart>
            </ResponsiveContainer>
          </div>
        </div>

        <div className="card glass">
          <div className="card-header">
            <Activity className="card-icon" /> Trade Volume Stream
          </div>
          <div className="chart-container">
            <ResponsiveContainer width="100%" height="100%">
              <LineChart data={data}>
                <CartesianGrid strokeDasharray="3 3" stroke="rgba(255,255,255,0.1)" />
                <XAxis dataKey="time" stroke="#9ca3af" fontSize={12} tickMargin={10} />
                <YAxis stroke="#9ca3af" fontSize={12} />
                <Tooltip 
                  contentStyle={{ backgroundColor: 'rgba(13, 17, 23, 0.9)', border: '1px solid rgba(255,255,255,0.1)', borderRadius: '8px' }}
                />
                <Line type="stepAfter" dataKey="volume" stroke="#00f2fe" strokeWidth={2} dot={false} isAnimationActive={false} />
              </LineChart>
            </ResponsiveContainer>
          </div>
        </div>
      </div>
    </div>
  );
}

export default App;
