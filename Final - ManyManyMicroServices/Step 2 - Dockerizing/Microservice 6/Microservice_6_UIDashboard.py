from kafka import KafkaConsumer
import os
import json
import threading
import time
import numpy as np
import requests
from flask import Flask, render_template
from plotly.subplots import make_subplots
import plotly.graph_objects as go
import plotly
import plotly.utils
import dash
import dash_core_components as dcc
import dash_html_components as html
from dash.dependencies import Input, Output
import base64


#Kafka Settings
bootstrap_hostname = os.environ.get('MY_KAFKA_BOOTSTRAP_HOSTNAME', '127.0.0.1')
bootstrap_port = os.environ.get('MY_KAFKA_BOOTSTRAP_PORT', '9092')
ms_8_addr = os.environ.get('MICROSERVICE_8_HOSTNAME', '127.0.0.1')
ms_8_port = os.environ.get('MICROSERVICE_8_FLASK_PORT', '5000')

recv_topic = 'microservice_6'
consumer_config = {
    'bootstrap_servers': f'{bootstrap_hostname}:{bootstrap_port}',
    'auto_offset_reset': 'latest',
    'enable_auto_commit': True,
}
consumer = KafkaConsumer(recv_topic, **consumer_config)
# 0.LOAD DATA FROM MICROSERVICE_8 (DB)
stock_prices = {stock: [] for stock in ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]}
signals_list = {stock: [] for stock in ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]}
initial_stock_symbols = ["AAPL", "GOOGL", "AMZN", "MSFT", "TSLA"]
for stock_symbol in initial_stock_symbols:
    url = f'http://{ms_8_addr}:{ms_8_port}/get_data?stock={stock_symbol}'
    response = requests.get(url)
    if response.status_code == 200:
        stock_data = response.json()[::-1]
        stock_prices[stock_symbol] = stock_data
        print(f"Loaded last 30 candles from microservice_8 (mongo) for {stock_symbol}.")
    else:
        print(f"Error fetching initial data for {stock_symbol} from microservice_8 (mongo). Run microservice_8 or we will run microservice_6 with empty data. (which is ok)")

# 1.DASH
app = Flask(__name__)
dash_app = dash.Dash(__name__, server=app, url_base_pathname='/dashboard/')
dash_app.layout = html.Div([
    dcc.Dropdown(
        id='stock-dropdown',
        options=[{'label': symbol, 'value': symbol} for symbol in stock_prices.keys()],
        value=initial_stock_symbols[0],
    ),
    dcc.Graph(id='candlestick-charts'),
    dcc.Graph(id='rsi-chart'),  # New graph for RSI
    html.Div([
        html.H4("Signals", style={'margin-right': '20px', 'font-size': '1.5em', 'font-family': 'Arial, sans-serif'}),
        dcc.Textarea(
            id='signals-textbox',
            value='',
            readOnly=True,
            style={'width': '100%', 'height': '100px', 'margin-right': '20px', 'font-size': '1.2em', 'font-family': 'Arial, sans-serif'},
        ),
    ], style={'display': 'flex', 'align-items': 'center'}),  # Align items in the center horizontally
    dcc.Interval(
        id='interval-component',
        interval=5*1000,  # in milliseconds
        n_intervals=0
    )
])


@dash_app.callback(
    [Output('candlestick-charts', 'figure'),
     Output('rsi-chart', 'figure'),  
     Output('signals-textbox', 'value')],
    [Input('stock-dropdown', 'value'),
     Input('interval-component', 'n_intervals')],
    prevent_initial_call=True
)
def update_layout(selected_stock, n_intervals):
    if not selected_stock or selected_stock not in stock_prices:
        raise PreventUpdate
    
    # Update Candlestick Chart
    fig_candlestick = make_subplots(rows=1, cols=1)
    stock_data = stock_prices[selected_stock]
    
    # Add Candlestick trace
    fig_candlestick.add_trace(go.Candlestick(
        open=[candle['opening_price'] for candle in stock_data],
        high=[candle['high'] for candle in stock_data],
        low=[candle['low'] for candle in stock_data],
        close=[candle['closing_price'] for candle in stock_data],
        name=selected_stock
    ))
    
    # Add EMA and SMA lines
    fig_candlestick.add_trace(go.Scatter(
        y=[candle['ema'] for candle in stock_data],
        mode='lines',
        name='EMA',
        line=dict(color='orange', width=2),
    ))
    
    fig_candlestick.add_trace(go.Scatter(
        y=[candle['sma'] for candle in stock_data],
        mode='lines',
        name='SMA',
        line=dict(color='green', width=2),
    ))
    
    fig_candlestick.update_layout(
        title=f'<b>{selected_stock} Candlestick Chart</b>',
        title_x=0.5,
        showlegend=True,
        paper_bgcolor='lightgray',
        plot_bgcolor='white',
    )
    
    # Update RSI Chart
    fig_rsi = make_subplots(rows=1, cols=1)
    fig_rsi.add_trace(go.Scatter(
        y=[candle['rsi'] for candle in stock_data],
        mode='lines',
        name='RSI',
        line=dict(color='purple', width=2),
    ))
    fig_rsi.update_layout(
        title=f'<b>{selected_stock} RSI Chart</b>',  # Use HTML tags for bold text
        title_x=0.5,  # Center the title
        showlegend=True,  # Show legend with RSI line
        yaxis=dict(range=[0, 100]),  # Set the y-axis range for RSI (0 to 100)
    )
    
    # Update Signals Textbox
    signals_text = '\n'.join([f"Our models suggested {signal[0]} on {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(signal[1]))}. Check it out!" for signal in signals_list[selected_stock][::-1][:3]])
    
    return fig_candlestick, fig_rsi, signals_text

# 2.KAFKA:
def process_message(message):
    global signals_list
    global stock_prices
    try:
        message_value = message.value.decode('utf-8')
        data = json.loads(message_value)

        if 'data_type' in data and 'stock_symbol' in data:
            print('Received Stock_symbol from Microservice 3.')
            # Format 1: "stock_price" data
            stock_symbol = data['stock_symbol']
            stock_prices[stock_symbol].append({
                'timestamp': data['timestamp'],
                'opening_price': data['opening_price'],
                'closing_price': data['closing_price'],
                'high': data['high'],
                'low': data['low'],
                'volume': data['volume'],
                'rsi': data['rsi'],
                'ema': data['ema'],
                'sma': data['sma']
            })
            stock_prices[stock_symbol] = stock_prices[stock_symbol][-200:]

        elif 'message' in data and 'stock_name' in data:
            print(f'Received Signal from Microservice 4: {data}')
            # Format 2: Signal Data
            signals_list[data['stock_name']].append([data['message'], time.time()])

        else:
            print("Unrecognized data format.")

    except json.JSONDecodeError as e:
        print(f"Error decoding JSON: {e}")
    except Exception as e:
        print(f"Error processing message: {e}")
def consumer_thread():
        global signals_list
        global stock_prices
        global consumer
        for message in consumer:
            process_message(message)

# KAFKA RUN:
consumer_thread_instance = threading.Thread(target=consumer_thread)
consumer_thread_instance.start()

print('Microservice 6 is Running.')
# DASH RUN:
dash_app.run_server(debug=True, port=5001, host='0.0.0.0')

