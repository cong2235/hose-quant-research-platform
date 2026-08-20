"""Cau hinh paper trading engine - tat ca doc tu env var de sau nay de thu nghiem
nhieu bo tham so. Default duoc chon dua tren calibration thuc do trong DB (xem
backend/app/api/predictions.py::get_opportunities): confidence>=0.6 -> accuracy
that ~71%, >=0.8 -> ~89%."""

import os

HORIZON = os.environ.get("PAPER_TRADE_HORIZON", "15m")
ENTRY_CONFIDENCE = float(os.environ.get("PAPER_TRADE_ENTRY_CONFIDENCE", "0.6"))
STACK_CONFIDENCE = float(os.environ.get("PAPER_TRADE_STACK_CONFIDENCE", "0.8"))
HOLD_MIN_CONFIDENCE = float(os.environ.get("PAPER_TRADE_HOLD_MIN_CONFIDENCE", "0.4"))
MAX_HOLD_MULTIPLIER = float(os.environ.get("PAPER_TRADE_MAX_HOLD_MULTIPLIER", "4"))

# Phase D: sizing fixed-fractional theo % von KHA DUNG (khong phai von ban dau co dinh) -
# thay cho BET_AMOUNT co dinh truoc day. 2% x 100tr = 2.000.000d, dung bang BET_AMOUNT cu
# de khong thay doi hanh vi ngay luc deploy (von kha dung ban dau = STARTING_CAPITAL).
STARTING_CAPITAL = float(os.environ.get("PAPER_TRADE_STARTING_CAPITAL", "100000000"))
BET_FRACTION_PCT = float(os.environ.get("PAPER_TRADE_BET_FRACTION_PCT", "0.02"))

# Chieu 29/07: T+2.5 (settlement_ts) hop ly voi horizon co tan suat giao dich ~khop chu
# ky thanh toan (vd 3d), nhung PHA VO horizon giao dich moi vai phut (15m) - toc do "rut
# von" (mo lenh moi) nhanh hon toc do "von ve" (2.5 ngay/lenh) hang nghin lan, khien
# available_cash sap xuong gan 0 chi sau vai gio (da xac nhan thuc te: 19.343d con lai tu
# 100 trieu). SETTLEMENT_ENABLED=false -> settle NGAY luc dong lenh (dung cho 15m).
SETTLEMENT_ENABLED = os.environ.get("PAPER_TRADE_SETTLEMENT_ENABLED", "true").lower() == "true"

# Gioi han so vi the dang mo dong thoi (tren MOI ma cong lai) - None = khong gioi han
# (hanh vi cu). Dung cho mo phong von nho (vd 10 trieu/3d): voi lo toi thieu 100CP o VN,
# 10 trieu gan nhu chi mua noi 1 lo 1 ma cung luc (da xac nhan qua gia thuc: MWG/FPT/VCB
# deu chiem 60-76% von 10 trieu chi voi 1 lo) - ep chi 1 vi the/lan cho sat thuc te.
_max_concurrent = os.environ.get("PAPER_TRADE_MAX_CONCURRENT_POSITIONS")
MAX_CONCURRENT_POSITIONS = int(_max_concurrent) if _max_concurrent else None

# Trailing-stop: du lieu thuc do duoc (180 lenh that) cho thay lenh thang chot trung
# binh sau ~4.4 phut (so voi horizon 15 phut) voi lai thuc te ~0.39% - CAO hon p50
# model du doan (~0.14%) nhung moi an duoc ~53% kich ban lac quan p90 (~0.73%) - vi
# "model_reversed" thoat ngay khi model dao dong nhe y kien MOI PHUT, khong phai vi
# gia thuc su dao chieu. Muc tieu: khi lenh DA lai vuot TRAILING_ACTIVATION_RETURN,
# chuyen sang bam theo dinh lai chua chot (peak) thay vi thoat theo bat ky dao dong
# nho nao cua model - chi thoat khi lai tut lai TRAILING_GIVEBACK_RETURN tu dinh, hoac
# khi model dao chieu voi do tin cay CAO (EXIT_STRONG_REVERSAL_CONFIDENCE) chu khong
# phai bat ky dao dong nhe nao qua HOLD_MIN_CONFIDENCE.
TRAILING_ACTIVATION_RETURN = float(os.environ.get("PAPER_TRADE_TRAILING_ACTIVATION_RETURN", "0.003"))
TRAILING_GIVEBACK_RETURN = float(os.environ.get("PAPER_TRADE_TRAILING_GIVEBACK_RETURN", "0.0015"))
EXIT_STRONG_REVERSAL_CONFIDENCE = float(os.environ.get("PAPER_TRADE_EXIT_STRONG_REVERSAL_CONFIDENCE", "0.75"))

# Phi giao dich + thue - THIEU truoc day, khien PnL hien thi "co lai" trong khi lai
# trung binh/lenh thang thuc te (~0.28%) con nho hon phi round-trip that (~0.3-0.5%),
# co the DAO NGUOC ket luan "co lai" mot khi tinh dung. Mac dinh uoc tinh CTCK online
# thong thuong - chinh lai qua env var theo bieu phi CTCK that cua nguoi dung.
BUY_FEE_PCT = float(os.environ.get("PAPER_TRADE_BUY_FEE_PCT", "0.0015"))
SELL_FEE_PCT = float(os.environ.get("PAPER_TRADE_SELL_FEE_PCT", "0.0015"))
SELL_TAX_PCT = float(os.environ.get("PAPER_TRADE_SELL_TAX_PCT", "0.001"))  # thue TNCN 0.1% co dinh theo luat
_ROUND_TRIP_COST_PCT = BUY_FEE_PCT + SELL_FEE_PCT + SELL_TAX_PCT  # ~0.4% mac dinh

# 07/08: ENTRY_CONFIDENCE (do CHAC CHAN VE HUONG) khong dam bao BIEN DO du lon de
# vuot phi - da xac nhan thuc te qua du lieu that (15m): ~13% lenh dong dung GIA VAO
# LENH (0.000% bien dong) van lo tinh phi, vi confidence cao khong dong nghia gia se
# di xa. Loc them theo |predicted_return_p50| (ky vong bien do tu chinh model, da co
# san trong message du doan) truoc khi vao lenh.
#
# 17/08: SUA LOI HIEU CHINH - ban dau dat = 1.5x chi phi round-trip (~0.6%) voi ky
# vong "chi cho qua neu vuot han phi", nhung KHONG kiem tra phan phoi p50 that cua
# model truoc - da xac nhan thuc te model 15m HIEN TAI chua bao gio du doan |p50|
# vuot 0.24% (trung vi = 0.000%) trong 1000 mau gan nhat, tuc nguong 0.6% chan TOAN
# BO giao dich, khong con la "loc bot" nua - gay ra 3 ngay lien tuc (14-17/08) khong
# co lenh 15m nao ma khong ai phat hien ngay. Ha xuong 0.05% - chi loc dung cac du
# doan "ky vong = 0 tuyet doi" (nguon loi thuan tuy phi da xac nhan truoc do), KHONG
# con gia vo dam bao vuot phi (van con van de goc: model hien tai it khi du doan bien
# do vuot noi chi phi round-trip ~0.4% o khung 15 phut - can huong xu ly khac, xem
# thao luan 14/08 ve keo dai horizon, khong phai chinh nguong nay them nua).
MIN_EXPECTED_RETURN_PCT = float(os.environ.get("PAPER_TRADE_MIN_EXPECTED_RETURN_PCT", "0.0005"))

# Circuit breaker mem: neu tong PnL (da tru phi) cac lenh DA DONG trong ngay hom nay
# roi xuong duoi -MAX_DAILY_LOSS_VND, ngung MO LENH MOI (van quan ly/dong lenh dang
# mo binh thuong) cho toi ngay giao dich ke tiep - chan chuoi thua lien tuc khong kiem soat.
MAX_DAILY_LOSS_VND = float(os.environ.get("PAPER_TRADE_MAX_DAILY_LOSS_VND", "1000000"))

# Loc thanh khoan: bo qua MO LENH MOI (khong anh huong lenh dang mo) tren ma co turnover
# trung binh 20 phien duoi nguong nay. Da do thuc te (thang 7/2026): SMC ~2.4 ty, CMG ~4.7
# ty, NKG ~19.5 ty VND/ngay - ro rang mong hon han phan con lai (80-580 ty) - 20 ty la
# nguong chia tach hop ly, loai duoc nhom mong nhat ma van giu da so ma trong pham vi.
MIN_AVG_TURNOVER_VND = float(os.environ.get("PAPER_TRADE_MIN_AVG_TURNOVER_VND", "20000000000"))
