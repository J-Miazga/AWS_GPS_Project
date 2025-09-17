# Vehicle Location Tracking (Kafka + Spark)

Projekt demonstruje przesyłanie i przetwarzanie strumieniowe danych GPS pojazdów z użyciem **Apache Kafka** oraz **Apache Spark Structured Streaming**.  
Dane są symulowane w Pythonie i zapisywane w postaci zbiorczej do pliku CSV.

---

## Jak uruchomić

1. Uruchom kontenery Dockera:
   ```bash
   docker-compose up -d
   ```
2. Doinstaluj pakiet w kontenerze spark
  ```bash
  docker compose exec spark bash -lc "python -m pip install --no-cache-dir --user kafka-python"
  ```
3. W terminalu wystartuj aplikację Spark Streaming:
   ```bash
   docker compose exec spark bash -lc    'spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 /home/jovyan/work/streaming.py'
   ```

4. W drugim terminalu uruchom producenta danych:
   ```bash
   docker compose exec spark bash -lc    'python /home/jovyan/work/producer.py'
   ```

---

## Struktura projektu

- **`producer.py`**  
  Generator danych – symuluje przejazdy samochodów i wysyła dane do **Kafka** na temat:
  - `car_id` – identyfikator pojazdu  
  - `start_time`, `end_time` – czas rozpoczęcia i zakończenia przejazdu  
  - `distance` – długość trasy  
  Dane wysyłane są co 1 sekundę do topiku `gps_data`.

- **`streaming.py`**  
  Konsument i przetwarzanie strumieniowe – odbiera dane z Kafka i w **Apache Spark Structured Streaming**:
  1. **Parsuje JSON** – zamiana danych wejściowych w kolumny.  
  2. **Konwertuje czas** – `start_time` i `end_time` na typ `timestamp`.  
  3. **Oblicza czas przejazdu** – kolumna `trip_duration` (w minutach).  
  4. **Agreguje dane** – średni czas przejazdu (`avg_trip_time`) dla każdego pojazdu.  
  5. **Dodaje znacznik czasu** – moment wyliczenia snapshotu.  
  6. **Zapisuje do CSV** – wynik (snapshot) w pliku `output/avg_trip_time.csv`.  

- **`docker-compose.yml`**  
  Definiuje środowisko z usługami:
  - **Zookeeper + Kafka** – kolejka i przesyłanie danych  
  - **Spark** – przetwarzanie strumieniowe  

---

## Użyte metody

- **Kafka Producer (`producer.py`)** – symulacja danych i wysyłanie ich do systemu strumieniowego.  
- **Spark Structured Streaming (`streaming.py`)** – analiza i agregacja danych w czasie rzeczywistym.  
- **Agregacja (avg)** – obliczanie średniego czasu przejazdu pojazdów.  
- **foreachBatch + Pandas** – zapis wyników do jednego pliku CSV.  
- **Checkpointing** – mechanizm gwarantujący poprawne działanie przy restartach i odtwarzanie stanu.

---
