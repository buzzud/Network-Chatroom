
# 組員：吳奕萱、413262251 周汶宸、413262304 劉品禎、413262330 胡蘊安、413262354

import socket
import threading

HOST = "127.0.0.1"
PORT = 5000
MAX_LINE = 8192

# 暱稱對應連線 Socket；每個連線另有專屬傳送鎖。
clients = {}
send_locks = {}
clients_lock = threading.Lock()


def read_message(reader):
    """從 TCP 串流讀取一則以換行分隔的 UTF-8 訊息。"""
    data = reader.readline(MAX_LINE + 1)
    if not data:
        return None
    if len(data) > MAX_LINE or not data.endswith(b"\n"):
        raise ValueError("訊息過長或格式錯誤")
    return data.decode("utf-8").rstrip("\r\n")


def send_packet(conn, header, payload=b""):
    """同一連線的標頭及選用二進位內容必須在同一把鎖內送出。"""
    if "\n" in header or "\r" in header:
        raise ValueError("標頭不可包含換行")
    data = (header + "\n").encode("utf-8")
    if len(data) > MAX_LINE:
        raise ValueError("訊息過長")
    with clients_lock:
        lock = send_locks.get(conn)
    if lock is None:
        raise ConnectionError("連線已關閉")
    with lock:
        with clients_lock:
            if send_locks.get(conn) is not lock:
                raise ConnectionError("連線已關閉")
        conn.sendall(data)
        if payload:
            conn.sendall(payload)


def send_message(conn, message):
    send_packet(conn, message)


def get_online_users():
    with clients_lock:
        return list(clients.keys())


def get_client(nickname):
    """提供 B、C 組員依暱稱尋找目標 Socket。"""
    with clients_lock:
        return clients.get(nickname)


def broadcast(message, exclude=None):
    # 先取得快照，避免傳送網路資料時長時間占用共用資料鎖。
    with clients_lock:
        connections = list(clients.values())
    for conn in connections:
        if conn is not exclude:
            try:
                send_message(conn, message)
            except OSError:
                pass


# ===== 負責人：周汶宸（群組廣播、私訊 — Server 端） =====
# 單則聊天內容上限（位元組）。必須遠小於 MAX_LINE，
# 因為 Server 轉送時會在前面加上「[暱稱] 」，加完不能超過單行上限。
MAX_TEXT = 2000


def handle_broadcast(conn, nickname, text):
    """MSG：把聊天內容轉給所有人（不含發話者，他自己的畫面已有）。"""
    text = text.strip()
    if not text:
        send_message(conn, "ERROR 訊息不可為空")
    elif len(text.encode("utf-8")) > MAX_TEXT:
        send_message(conn, "ERROR 訊息過長")
    else:
        broadcast(f"[{nickname}] {text}", exclude=conn)


def handle_private_message(conn, nickname, args):
    """PM 對象 內容：只轉給指定使用者，並回覆發話者確認。"""
    # 暱稱不含空白（登入時已檢查），所以第一個空白前一定是對象暱稱。
    target, _, text = args.partition(" ")
    text = text.strip()
    if not target or not text:
        send_message(conn, "ERROR 用法：/w 暱稱 訊息")
        return
    if len(text.encode("utf-8")) > MAX_TEXT:
        send_message(conn, "ERROR 訊息過長")
        return
    if target == nickname:
        send_message(conn, "ERROR 不能傳私訊給自己")
        return
    target_conn = get_client(target)  # 在 clients_lock 保護下查字典
    if target_conn is None:
        send_message(conn, f"ERROR 找不到使用者「{target}」，請用 /list 確認")
        return
    try:
        send_message(target_conn, f"[私訊 來自 {nickname}] {text}")
    except OSError:
        # 對方剛好斷線。若不接住，例外會傳到 handle_client 而關掉發話者的連線。
        send_message(conn, f"ERROR 無法傳給「{target}」，對方可能剛離線")
        return
    send_message(conn, f"[私訊 傳給 {target}] {text}")


# ===== 負責人：胡蘊安（檔案傳輸 — Server 端） =====
# 協定：Client 先送一行標頭「FILE 對象 大小 檔名」，緊接著送出「大小」個位元組的檔案內容。
#       Server 讀完全部內容後，以「FILE 發送者 大小 檔名」加上同樣的內容轉給對象。
# TCP 是沒有訊息邊界的位元組串流，所以一定要先告知大小，接收端才知道檔案內容讀到哪裡結束。
MAX_FILE_SIZE = 10 * 1024 * 1024  # 單一檔案上限 10 MB（Server 轉送前會先整個放在記憶體）
MAX_FILENAME = 100                # 檔名長度上限（字元數）
CHUNK_SIZE = 64 * 1024            # 每次從 Socket 讀取的區塊大小


def format_size(size):
    """把位元組數轉成好讀的單位，例如 1536 → 1.5 KB。"""
    if size < 1024:
        return f"{size} B"
    if size < 1024 * 1024:
        return f"{size / 1024:.1f} KB"
    return f"{size / 1024 / 1024:.1f} MB"


def read_file_data(reader, size):
    """從同一個 reader 分段讀取剛好 size 位元組的檔案內容。"""
    chunks = []
    remaining = size
    while remaining > 0:
        chunk = reader.read(min(CHUNK_SIZE, remaining))
        if not chunk:
            # 對方在檔案傳完前就斷線了
            raise ConnectionError("檔案內容未完整接收，連線中斷")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def handle_file_transfer(conn, nickname, args, reader):
    """FILE 對象 大小 檔名：接收完整檔案內容，再轉送給指定對象。"""
    # "阿華 2048 my file.txt" → ["阿華", "2048", "my file.txt"]（檔名可以含空白，所以放最後）
    parts = args.split(" ", 2)
    # 大小不正確就無法得知內容在哪裡結束，後面的資料流已經對不齊，只能關閉連線。
    if len(parts) < 3 or not (parts[1].isascii() and parts[1].isdigit()):
        raise ValueError("檔案標頭格式錯誤")
    target, size, filename = parts[0], int(parts[1]), parts[2]
    if size > MAX_FILE_SIZE:
        raise ValueError("檔案超過大小上限")

    # 不論之後能不能轉送，都要先把內容讀完，下一則指令才能被正確解析。
    data = read_file_data(reader, size)

    if not filename.strip() or len(filename) > MAX_FILENAME:
        send_message(conn, "ERROR 檔名不合法")
        return
    if target == nickname:
        send_message(conn, "ERROR 不能傳檔案給自己")
        return
    target_conn = get_client(target)  # 在 clients_lock 保護下查字典
    if target_conn is None:
        send_message(conn, f"ERROR 找不到使用者「{target}」，請用 /list 確認")
        return
    try:
        # send_packet 會在「對方的傳送鎖」內一次送出標頭與內容，
        # 期間其他執行緒（例如別人的廣播）不會插進來，對方才能正確切出檔案內容。
        send_packet(target_conn, f"FILE {nickname} {size} {filename}", data)
    except OSError:
        send_message(conn, f"ERROR 無法傳給「{target}」，對方可能剛離線")
        return
    print(f"{nickname} 傳送檔案「{filename}」給 {target}（{format_size(size)}）")
    send_message(conn, f"[檔案 傳給 {target}] {filename}（{format_size(size)}）傳送完成")


def handle_extra_command(conn, nickname, command, args, reader):
    """B/C/D 功能整合入口：完成處理回傳 True，未處理回傳 False。"""
    # B：MSG、PM（使用 broadcast、get_client、send_message）
    if command == "MSG":
        handle_broadcast(conn, nickname, args)
        return True
    if command == "PM":
        handle_private_message(conn, nickname, args)
        return True
    # C：FILE（以同一 reader 讀取指定長度內容，再使用 send_packet）
    if command == "FILE":
        handle_file_transfer(conn, nickname, args, reader)
        return True
    # D：GAME、GUESS、HISTORY（使用自己的遊戲鎖與紀錄鎖）
    return False


def handle_client(conn, addr):
    nickname = None
    announced = False
    quit_requested = False
    send_lock = threading.RLock()
    with clients_lock:
        send_locks[conn] = send_lock
    print(f"Client 已連線：{addr}")

    try:
        with conn.makefile("rb") as reader:
            # 登入前只接受 LOGIN 或 QUIT 指令。
            while nickname is None:
                message = read_message(reader)
                if message is None:
                    return
                if message == "QUIT":
                    quit_requested = True
                    return
                if not message.startswith("LOGIN "):
                    send_message(conn, "ERROR 請輸入暱稱")
                    continue
                name = message[6:].strip()
                if (not 1 <= len(name) <= 20 or
                        any(c.isspace() or not c.isprintable() for c in name)):
                    send_message(conn, "ERROR 暱稱須為1至20字且不可包含空白或控制字元")
                    continue

                # 檢查及登記須在同一把鎖內，防止同時登入同名。
                # 傳送鎖確保 OK 一定早於其他執行緒送來的通知。
                with send_lock:
                    with clients_lock:
                        if name not in clients:
                            clients[name] = conn
                            nickname = name
                    if nickname is None:
                        send_message(conn, "ERROR 暱稱已被使用")
                        continue
                    send_message(conn, f"OK 歡迎 {nickname} 加入聊天室！")

                announced = True
                print(f"{nickname} 已登入")
                broadcast(f"[系統] {nickname} 已加入聊天室", exclude=conn)

            # 登入成功後，持續接收並分派指令。
            while True:
                message = read_message(reader)
                if message is None:
                    break
                command, _, args = message.partition(" ")
                if command == "LIST" and not args:
                    users = get_online_users()
                    # 拆成多行可避免非常長的線上名單超過單則上限。
                    text = f"目前線上 {len(users)} 人：" + "、".join(users)
                    if len((text + "\n").encode("utf-8")) <= MAX_LINE:
                        send_message(conn, text)
                    else:
                        send_message(conn, f"目前線上 {len(users)} 人：")
                        for user in users:
                            send_message(conn, user)
                elif command == "QUIT" and not args:
                    quit_requested = True
                    break
                elif handle_extra_command(conn, nickname, command, args, reader):
                    continue
                elif command == "FILE":
                    # 尚未整合檔案接收時，不可把二進位資料當文字解析。
                    send_message(conn, "ERROR 檔案傳輸尚未整合，連線將關閉")
                    break
                else:
                    send_message(conn, "ERROR 此功能尚未整合或指令錯誤")

    except (OSError, UnicodeError, ValueError) as error:
        print(f"連線錯誤：{addr} {error}")
    finally:
        # 正常登出及意外斷線使用同一套清理流程。
        with send_lock:
            with clients_lock:
                if nickname is not None and clients.get(nickname) is conn:
                    del clients[nickname]
            if quit_requested:
                try:
                    send_message(conn, "BYE 再見！")
                except OSError:
                    pass
            with clients_lock:
                send_locks.pop(conn, None)
            conn.close()
        if announced:
            print(f"{nickname} 已離線")
            broadcast(f"[系統] {nickname} 已離開聊天室")
        print(f"Client 已斷線：{addr}")


def main():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.bind((HOST, PORT))
        server.listen(10)
        # 定期結束 accept 的等待，方便 Windows 使用 Ctrl+C 停止。
        server.settimeout(0.5)
        print("Server 已啟動")
        print(f"正在監聽 {HOST}:{PORT}")
        try:
            while True:
                try:
                    conn, addr = server.accept()
                except socket.timeout:
                    continue
                conn.setblocking(True)
                threading.Thread(
                    target=handle_client,
                    args=(conn, addr),
                    daemon=True
                ).start()
        except KeyboardInterrupt:
            print("\nServer 已停止")


if __name__ == "__main__":
    main()
