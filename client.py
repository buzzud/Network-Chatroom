
# 組員：吳奕萱 413262251、周汶宸 413262304、劉品禎 413262330 、 胡蘊安 413262354

import os
import socket
import threading

HOST = "127.0.0.1"
PORT = 5000
MAX_LINE = 8192
send_lock = threading.Lock()


# ===== 負責人：吳奕萱（Client TCP 訊息收發與共用通訊工具 — Client 端） =====
# 提供登入流程及其他組員功能共用的 TCP 訊息讀取與傳送工具。
def read_message(reader):
    data = reader.readline(MAX_LINE + 1)
    if not data:
        return None
    if len(data) > MAX_LINE or not data.endswith(b"\n"):
        raise ValueError("訊息過長或格式錯誤")
    return data.decode("utf-8").rstrip("\r\n")


def send_packet(client, header, payload=b""):
    # 檔案標頭及內容預留同一傳送鎖，避免與文字指令交錯。
    if "\n" in header or "\r" in header:
        raise ValueError("指令不可包含換行")
    data = (header + "\n").encode("utf-8")
    if len(data) > MAX_LINE:
        raise ValueError("訊息過長")
    with send_lock:
        client.sendall(data)
        if payload:
            client.sendall(payload)


def send_message(client, message):
    send_packet(client, message)


# ===== 負責人：周汶宸（群組聊天、私訊 — Client 端） =====
MAX_TEXT = 2000  # 單則聊天內容上限（位元組），要和 Server 的設定一致


def send_chat(client, command, text):
    """送出 MSG/PM 前先檢查長度，避免 send_packet 丟 ValueError 讓程式結束。"""
    if len(text.encode("utf-8")) > MAX_TEXT:
        print(f"訊息太長（上限約 {MAX_TEXT // 3} 個中文字）")
        return
    send_message(client, command)


# ===== 負責人：胡蘊安（檔案傳輸 — Client 端） =====
MAX_FILE_SIZE = 10 * 1024 * 1024  # 單一檔案上限 10 MB，要和 Server 的設定一致
MAX_FILENAME = 100                # 檔名長度上限（字元數），要和 Server 的設定一致
CHUNK_SIZE = 64 * 1024            # 每次傳送／接收的區塊大小
DOWNLOAD_DIR = "downloads"        # 收到的檔案存放的資料夾
INVALID_CHARS = '<>:"/\\|?*'      # Windows 檔名不允許的字元
RESERVED_NAMES = ({"CON", "PRN", "AUX", "NUL"} |
                  {f"COM{i}" for i in range(1, 10)} |
                  {f"LPT{i}" for i in range(1, 10)})  # Windows 保留的裝置名稱


def format_size(size):
    """把位元組數轉成好讀的單位，例如 1536 → 1.5 KB。"""
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    return f"{size / 1024 / 1024:.1f} MB"


def show_progress(action, done, total):
    """在同一行顯示進度百分比（\\r 讓游標回到行首，覆蓋上一次的數字）。"""
    percent = 100 if total == 0 else done * 100 // total
    print(f"\r{action}中…… {percent:3d}%", end="", flush=True)


def send_file(client, target, path):
    """/send 暱稱 檔案路徑：讀取檔案後，分段送出並顯示進度。"""
    # 把檔案拖曳到命令提示字元時，路徑前後會自動加上引號，要先去掉。
    path = path.strip().strip('"')
    if not os.path.isfile(path):
        print(f"找不到檔案：{path}")
        return
    filename = os.path.basename(path)
    if len(filename) > MAX_FILENAME:
        print(f"檔名太長（上限 {MAX_FILENAME} 字）")
        return
    try:
        # 先整個讀進記憶體：標頭裡寫的大小一定會和實際送出的內容一致。
        with open(path, "rb") as file:
            data = file.read(MAX_FILE_SIZE + 1)
    except OSError as error:
        print(f"無法讀取檔案：{error}")
        return
    if len(data) > MAX_FILE_SIZE:
        print(f"檔案太大（上限 {format_size(MAX_FILE_SIZE)}）")
        return

    header = f"FILE {target} {len(data)} {filename}\n".encode("utf-8")
    # 標頭與內容必須在同一把傳送鎖內送完，中間不能夾雜其他指令，
    # 否則 Server 會把聊天文字誤當成檔案內容。
    with send_lock:
        client.sendall(header)
        sent = 0
        show_progress("傳送", 0, len(data))
        while sent < len(data):
            chunk = data[sent:sent + CHUNK_SIZE]
            client.sendall(chunk)
            sent += len(chunk)
            show_progress("傳送", sent, len(data))
    print(f"\n已送出「{filename}」（{format_size(len(data))}），等待 Server 轉送……")


def safe_filename(filename):
    """去除路徑與 Windows 不允許的字元，避免對方用「..\\」之類的檔名把檔案寫到別的資料夾。"""
    name = filename.replace("\\", "/").split("/")[-1]
    name = "".join("_" if c in INVALID_CHARS or not c.isprintable() else c
                   for c in name)
    name = name.strip(" .")  # Windows 檔名結尾不可以是空白或句點
    if not name:
        name = "file"
    if name.split(".")[0].upper() in RESERVED_NAMES:
        name = "_" + name
    return name


def save_file(filename, data):
    """存進 downloads 資料夾；已有同名檔案時自動改名為「檔名 (1).副檔名」。"""
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    stem, ext = os.path.splitext(safe_filename(filename))
    path = os.path.join(DOWNLOAD_DIR, stem + ext)
    count = 1
    while True:
        try:
            # "xb" 模式：檔案已存在時會失敗，保證不會覆蓋舊檔案
            with open(path, "xb") as file:
                file.write(data)
            return path
        except FileExistsError:
            path = os.path.join(DOWNLOAD_DIR, f"{stem} ({count}){ext}")
            count += 1


def receive_file(reader, message):
    """FILE 發送者 大小 檔名：從同一個 reader 讀取檔案內容並存檔。"""
    parts = message[5:].split(" ", 2)
    if len(parts) < 3 or not (parts[1].isascii() and parts[1].isdigit()):
        raise ValueError("檔案標頭格式錯誤")
    sender, size, filename = parts[0], int(parts[1]), parts[2]
    print(f"\n[檔案 來自 {sender}] 正在接收「{filename}」（{format_size(size)}）")

    # 一定要用同一個 reader 讀：reader 內部可能已經預先讀進一部分檔案內容。
    chunks = []
    received = 0
    show_progress("接收", 0, size)
    while received < size:
        chunk = reader.read(min(CHUNK_SIZE, size - received))
        if not chunk:
            raise ConnectionError("檔案內容未完整接收")
        chunks.append(chunk)
        received += len(chunk)
        show_progress("接收", received, size)
    print()

    # 內容已全部讀完，就算存檔失敗也不會影響後面訊息的解析。
    try:
        path = save_file(filename, b"".join(chunks))
    except OSError as error:
        print(f"檔案儲存失敗：{error}")
        return
    print(f"已儲存至 {os.path.abspath(path)}")


# ===== 負責人：劉品禎（猜數字遊戲、聊天紀錄 — Client 端） =====
GAME_MIN = 1      # 猜數字範圍，要和 Server 的設定一致
GAME_MAX = 100
HISTORY_MAX = 50  # /history 最多幾則，要和 Server 的設定一致


def send_game(client, parts):
    """/game 開新局；/game stop 結束這一局並公布答案。"""
    if len(parts) == 1:
        send_message(client, "GAME")
    elif len(parts) == 2 and parts[1].lower() == "stop":
        send_message(client, "GAME STOP")
    else:
        print("用法：/game 開新局，/game stop 結束這一局")


def send_guess(client, parts):
    """/guess 數字：先在 Client 檢查是不是範圍內的整數，再送出 GUESS。"""
    if len(parts) != 2 or not (parts[1].isascii() and parts[1].isdigit()):
        print(f"用法：/guess {GAME_MIN}～{GAME_MAX} 的整數")
        return
    number = int(parts[1])
    if not GAME_MIN <= number <= GAME_MAX:
        print(f"請輸入 {GAME_MIN}～{GAME_MAX} 之間的數字")
        return
    send_message(client, f"GUESS {number}")


def send_history(client, parts):
    """/history [筆數]：向 Server 要最近的聊天紀錄（不給筆數就是 20 則）。"""
    if len(parts) == 1:
        send_message(client, "HISTORY")
    elif (len(parts) == 2 and parts[1].isascii() and parts[1].isdigit()
          and 1 <= int(parts[1]) <= HISTORY_MAX):
        send_message(client, f"HISTORY {int(parts[1])}")
    else:
        print(f"用法：/history 或 /history 1～{HISTORY_MAX}")


def handle_extra_input(client, message):
    """B/C/D 擴充入口：已處理輸入回傳 True。"""
    # B：一般聊天文字、/w 私訊
    if message.startswith("/"):
        # "/w 小明 你好 嗎" → ["/w", "小明", "你好 嗎"]
        parts = message.split(maxsplit=2)
        if parts[0] == "/w":
            if len(parts) < 3:
                print("用法：/w 暱稱 訊息")
            else:
                send_chat(client, f"PM {parts[1]} {parts[2]}", parts[2])
            return True
        # 其他 / 開頭的指令不是 B 負責，交給 C、D 的處理（找不到才回傳 False）。
    else:
        send_chat(client, f"MSG {message}", message)
        return True
    # C：/send 檔案傳送
    # "/send 阿華 C:\my file.txt" → ["/send", "阿華", "C:\my file.txt"]（路徑可以含空白）
    if parts[0] == "/send":
        if len(parts) < 3:
            print("用法：/send 暱稱 檔案路徑")
        else:
            send_file(client, parts[1], parts[2])
        return True
    # D：/game、/guess、/history
    if parts[0] == "/game":
        send_game(client, parts)
        return True
    if parts[0] == "/guess":
        send_guess(client, parts)
        return True
    if parts[0] == "/history":
        send_history(client, parts)
        return True
    return False


def handle_extra_message(reader, message):
    """C 等組員可處理特殊標頭；已處理回傳 True。"""
    # FILE 接收必須使用同一 reader 讀取指定長度，不可混用 recv。
    if message.startswith("FILE "):
        receive_file(reader, message)
        return True
    return False


# ===== 負責人：吳奕萱（背景接收 Thread 與系統通知 — Client 端） =====
# 背景執行緒持續接收 Server 的登入、離線及其他系統訊息。
def receive_messages(reader, stopped):
    # 登入後只有此背景執行緒可以讀取 Socket 資料。
    try:
        while not stopped.is_set():
            message = read_message(reader)
            if message is None:
                if not stopped.is_set():
                    print("\nServer 已斷線，請按 Enter 結束")
                break
            if message.startswith("BYE "):
                print("\n" + message[4:])
                break
            if handle_extra_message(reader, message):
                continue
            if message.startswith("FILE "):
                print("\n檔案接收尚未整合，請按 Enter 結束")
                break
            print("\n" + message, flush=True)
    except (OSError, UnicodeError, ValueError):
        if not stopped.is_set():
            print("\n連線已中斷，請按 Enter 結束")
    finally:
        stopped.set()


# ===== 負責人：吳奕萱（Client Socket 連線、登入、暱稱重試、線上名單查詢與登出 — Client 端） =====
# 負責連線 Server、處理登入回覆，並啟動背景接收執行緒。
def main():
    stopped = threading.Event()
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as client:
        try:
            client.connect((HOST, PORT))
            print("成功連線至 Server")
            print("=" * 35)
            print("       多功能聊天室登入系統")
            print("=" * 35)
            with client.makefile("rb") as reader:
                # 登入階段由主執行緒接收登入結果。
                while True:
                    nickname = input("請輸入你的暱稱：").strip()
                    if nickname == "/quit":
                        send_message(client, "QUIT")
                        return
                    try:
                        send_message(client, f"LOGIN {nickname}")
                    except ValueError as error:
                        print(error)
                        continue
                    response = read_message(reader)
                    if response is None:
                        print("Server 已斷線")
                        return
                    if response.startswith("OK "):
                        print(response[3:])
                        break
                    print(response.removeprefix("ERROR "))

                print("=" * 35)
                print("聊天室功能")
                print("直接輸入文字  群組聊天")
                print("/w 暱稱 訊息  私訊")
                print("/send 暱稱 檔案路徑  傳送檔案（上限 10 MB）")
                print("/game  開一局猜數字（/game stop 結束）")
                print("/guess 數字  猜數字")
                print("/history [筆數]  查看聊天紀錄")
                print("/list  查看線上使用者")
                print("/quit  離開聊天室")
                print("=" * 35)

                # 背景接收通知；主執行緒持續處理鍵盤輸入。
                receiver = threading.Thread(
                    target=receive_messages,
                    args=(reader, stopped),
                    daemon=True
                )
                receiver.start()
                try:
                    while not stopped.is_set():
                        message = input(f"[{nickname}]：").strip()
                        if stopped.is_set():
                            break
                        if not message:
                            continue
                        if message == "/list":
                            send_message(client, "LIST")
                        elif message == "/quit":
                            send_message(client, "QUIT")
                            receiver.join(timeout=3)
                            break
                        elif not handle_extra_input(client, message):
                            print("此功能尚未整合，目前支援 /list、/quit")
                finally:
                    stopped.set()
                    # 解除背景執行緒的讀取等待，再關閉 reader。
                    try:
                        client.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                    receiver.join()
        except (OSError, UnicodeError, ValueError) as error:
            print(f"連線錯誤：{error}")
        except (KeyboardInterrupt, EOFError):
            print("\n離開聊天室")


if __name__ == "__main__":
    main()
