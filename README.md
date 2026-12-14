A7670G Two-Way MQTT Communication
**Overview**
This project implements two-way MQTT communication using the A7670G GSM/LTE module through AT commands over UART serial communication.

The implementation allows the modem to establish a cellular network connection, connect to an MQTT broker, publish data to a specified MQTT topic, and receive incoming messages through an MQTT subscription.

The application also includes network registration monitoring, serial communication handling, MQTT connection management, and automatic reconnection mechanisms to improve communication reliability.

**Features**
- UART serial communication with the A7670G GSM/LTE module.
- Modem initialization using AT commands.
- SIM card readiness verification.
- Cellular network registration monitoring.
- APN configuration for cellular data connectivity.
- MQTT broker connection using modem AT commands.
- MQTT topic subscription for receiving messages.
- MQTT message publishing at configurable intervals.
- Incoming MQTT topic and payload processing.
- Automatic MQTT reconnection after connection failures.
- Serial reader thread for asynchronous modem responses.
- Error handling and modem synchronization.
- JSON-formatted data transmission.
- 
**Hardware Requirements**
- A7670G GSM/LTE module.
- SIM card with an active cellular data package.
- Embedded Linux development board or host system with UART access.
- Appropriate power supply for the modem.
- UART serial connection between the host and modem.
**Software Requirements**
- Python 3
- pySerial
- Linux operating system with serial interface access.
Python Dependencies
Install the required library:
pip install pyserial
The following Python standard libraries are also used:
- time
- json
- threading
- queue
- re
- datetime
**Configuration**
Configure the following parameters according to your hardware and network environment:
Parameter	Description
SERIAL_PORT	UART interface connected to the modem
BAUD_RATE	Serial communication baud rate
APN	Cellular network APN
MQTT_BROKER	MQTT broker hostname
MQTT_PORT	MQTT broker port
CLIENT_ID	MQTT client identifier
PUBLISH_TOPIC	Topic used for publishing messages
SUBSCRIBE_TOPIC	Topic used for receiving messages
PUBLISH_INTERVAL	Publishing interval in seconds
MQTT_QOS	MQTT Quality of Service levelCommunication Workflow
1. Initialize UART communication with the A7670G module.
2. Disable modem command echo and configure error reporting.
3. Verify SIM card readiness.
4. Check cellular network registration.
5. Configure the cellular APN.
6. Start the modem's MQTT service.
7. Establish a connection with the MQTT broker.
8. Subscribe to the configured MQTT topic.
9. Generate and publish JSON-formatted data periodically.
10. Receive and process incoming MQTT messages.
11. Monitor connection status and reconnect when necessary.
