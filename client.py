
# 組員：吳奕萱、413262251 周汶宸、413262304 劉品禎、413262330 胡蘊安、413262354

import socket
import threading

HOST = "127.0.0.1"
PORT = 5000
MAX_LINE = 8192
send_lock = threading.Lock()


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
    # D：/game、/guess、/history
    return False


def handle_extra_message(reader, message):
    """C 等組員可處理特殊標頭；已處理回傳 True。"""
    # FILE 接收必須使用同一 reader 讀取指定長度，不可混用 recv。
    return False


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
