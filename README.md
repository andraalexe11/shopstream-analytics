# ShopStream Analytics (Lambda Architecture)

## Setup
1. Create virtual environment and install dependencies:
   ```bash
   python -m venv venv
   venv\Scripts\activate      # Windows
   # source venv/bin/activate  # Mac/Linux
   pip install -r requirements.txt

   
2. Start Docker infrastructure (requires Docker Desktop running):

    ```bash
    docker compose up -d
    ```

3. The `minio-init` service creates the `shopstream-raw` and `shopstream-analytics` buckets automatically
   and then exits (status `Exited (0)` in `docker compose ps -a` is expected). You can browse them in the
   MinIO Console at http://localhost:9001 (admin / password123).

4. (Windows only) Ensure winutils.exe and hadoop.dll exist in C:\hadoop\bin.

5. Run Pipeline (4 Terminals)
Terminal 1 (Streaming): python src/streaming/spark_streaming_job.py

Terminal 2 (Producer): python src/generator/clickstream_producer.py

Terminal 3 (Batch - run after ~30s): python src/batch/spark_batch_enrichment.py

Terminal 4 (Dashboard): streamlit run src/dashboard/app.py