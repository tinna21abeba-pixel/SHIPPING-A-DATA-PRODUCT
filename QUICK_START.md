## QUICK SETUP & VERIFICATION GUIDE

### ⏱️ 5-Minute Setup

```bash
# 1. Create virtual environment
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Copy environment template
cp .env.example .env

# 4. Edit .env with your Telegram credentials
nano .env
# Add these from https://my.telegram.org:
# TELEGRAM_API_ID=your_id
# TELEGRAM_API_HASH=your_hash
# TELEGRAM_PHONE=+your_phone
# POSTGRES_PASSWORD=your_password (change from default)
```

---

### ✅ Verification Checklist (Run These)

```bash
# Test 1: Python environment
python --version  # Should be 3.10+

# Test 2: Check all required files exist
ls scraper.py load_to_postgres.py pipeline.py
ls api/main.py api/database.py api/schemas.py
ls src/yolo_detect.py scripts/load_yolo_detections.py
ls README.md FINAL_REPORT.md SUBMISSION_CHECKLIST.md

# Test 3: Check dbt models
ls models/staging/stg_telegram_messages.sql
ls models/marts/dim_channels.sql
ls models/marts/dim_dates.sql
ls models/marts/fct_messages.sql
ls models/marts/fct_image_detections.sql

# Test 4: Verify git status (no sensitive files)
git status
# Should NOT show: .env, logs/, data/

# Test 5: Check requirements installed
python -c "import telethon; import dbt; import fastapi; import dagster; print('✅ All imports OK')"
```

---

### 🧪 Quick Local Test (Without Database)

```bash
# Verify syntax (Python)
python -m py_compile scraper.py
python -m py_compile load_to_postgres.py
python -m py_compile pipeline.py
python -m py_compile api/main.py
python -m py_compile src/yolo_detect.py

# Verify FastAPI loads
python -c "from api.main import app; print('✅ API loads correctly')"

# Verify Dagster pipeline
python -c "from pipeline import defs; print('✅ Dagster pipeline loads correctly')"

# Verify dbt project structure
dbt parse --profiles-dir .
# Should succeed without errors
```

---

### 📚 With Docker (Recommended for Full Test)

```bash
# 1. Start services
docker-compose up -d

# 2. Check services running
docker-compose ps
# Should show: postgres, app

# 3. Wait 10 seconds for PostgreSQL to start
sleep 10

# 4. Verify PostgreSQL connection
docker-compose exec postgres psql -U postgres -c "SELECT version();"

# 5. Run scraper (will attempt to connect)
docker-compose exec app python scraper.py
# Will need Telegram credentials from .env

# 6. Run dbt (if raw data exists)
docker-compose exec app dbt test --profiles-dir .

# 7. Start API
docker-compose exec app uvicorn api.main:app --host 0.0.0.0

# 8. Test API
curl http://localhost:8000/api/reports/top-products

# 9. Stop services
docker-compose down
```

---

### 📤 Push to GitHub

```bash
# Check what will be committed
git status

# Verify .gitignore is working
git status | grep -E "\.env|logs/|data/" 
# Should return nothing

# Add and commit
git add .
git commit -m "final: complete ELT pipeline with all deliverables"

# Push
git push origin main

# Verify on GitHub
# Visit https://github.com/your-username/medical-telegram-warehouse
# Should see all files except .env, logs/, data/
```

---

### 🔍 Final Checklist Before Submission

- [ ] All 5 tasks implemented (Task 1-5)
- [ ] README.md comprehensive and clear
- [ ] FINAL_REPORT.md includes architecture diagrams
- [ ] SUBMISSION_CHECKLIST.md complete
- [ ] No credentials exposed (.env not committed)
- [ ] dbt project can be parsed: `dbt parse --profiles-dir .`
- [ ] Python files have no syntax errors
- [ ] All imports work: `python -c "import telethon; import fastapi; import dagster"`
- [ ] API can start: `uvicorn api.main:app` (may fail if DB not running, but app loads)
- [ ] Pipeline can load: `python -c "from pipeline import defs"`
- [ ] GitHub repo has all code (no .env, no logs/, no data/)
- [ ] Submission deadline is June 30, 2026, 8:00 PM UTC ✅

---

### 🎯 What Each File Does

| File | Purpose | Status |
|------|---------|--------|
| `scraper.py` | Extracts from Telegram | ✅ Complete |
| `load_to_postgres.py` | Loads raw data | ✅ Complete |
| `models/staging/stg_telegram_messages.sql` | Cleans data | ✅ Complete |
| `models/marts/dim_channels.sql` | Channel dimension | ✅ Complete |
| `models/marts/dim_dates.sql` | Date dimension | ✅ Complete |
| `models/marts/fct_messages.sql` | Message facts | ✅ Complete |
| `models/marts/fct_image_detections.sql` | Image facts | ✅ Complete |
| `src/yolo_detect.py` | Object detection | ✅ Complete |
| `scripts/load_yolo_detections.py` | Load detections | ✅ Complete |
| `api/main.py` | 4 API endpoints | ✅ Complete |
| `api/database.py` | DB connection | ✅ Complete |
| `api/schemas.py` | Pydantic models | ✅ Complete |
| `pipeline.py` | Dagster orchestration | ✅ Complete |
| `README.md` | Setup guide | ✅ Complete |
| `FINAL_REPORT.md` | Architecture & analysis | ✅ Complete |
| `SUBMISSION_CHECKLIST.md` | This checklist | ✅ Complete |

---

### 💡 Pro Tips

1. **For GitHub:** Make sure `.gitignore` includes:
   ```
   .env
   logs/
   data/
   __pycache__/
   *.pyc
   .DS_Store
   ```

2. **For Documentation:** Keep READMEs clean - reviewers scan quickly
   - Clear headings
   - Code blocks for technical content
   - Links between docs
   - Troubleshooting section

3. **For Code Quality:**
   - Add docstrings to main functions
   - Use type hints for clarity
   - Centralize configuration (use .env)
   - Log errors with context

4. **For Testing:**
   - Always run: `dbt test --profiles-dir .` before committing
   - Verify imports: `python -c "import [module]"`
   - Check syntax: `python -m py_compile [file]`

5. **For Submission:**
   - Double-check deadline: June 30, 2026, 8:00 PM UTC
   - Save repository URL
   - Keep screenshots of API/Dagster for reference
   - Have tutor contact info handy for questions

---

### ❓ If Anything Fails

```bash
# Check Python syntax
python -m py_compile src/yolo_detect.py

# Check dbt syntax
dbt parse --profiles-dir .

# Check imports
python -c "import telethon; from api.main import app"

# Check git status
git status
git log --oneline -5

# See what would be committed
git diff --cached

# View recent changes
git diff HEAD^ HEAD
```

---

### 📞 Support Resources

1. **README.md** - Troubleshooting section
2. **FINAL_REPORT.md** - Architecture deep-dive
3. **Code comments** - Implementation details
4. **Inline docstrings** - Function documentation
5. **GitHub Issues** - Track any bugs found

---

**Status:** ✅ All files ready for final submission  
**Next Step:** Verify setup, test locally, push to GitHub, submit link  
**Deadline:** June 30, 2026, 8:00 PM UTC
