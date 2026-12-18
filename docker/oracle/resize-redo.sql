-- Redo log mặc định của image chỉ 2 x 10MB. LogMiner với redo_log_catalog ghi dictionary vào redo
-- (vài MB mỗi lần) -> log switch liên tục, file online bị ghi đè khi đang mine -> ORA-01368.
-- Thay bằng 3 group x 200MB (production thường >= 1GB, switch khoảng 15-30 phút/lần).
SET SERVEROUTPUT ON
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER DATABASE ADD LOGFILE GROUP 3 ('/opt/oracle/oradata/FREE/redo03.log') SIZE 200M;
ALTER DATABASE ADD LOGFILE GROUP 4 ('/opt/oracle/oradata/FREE/redo04.log') SIZE 200M;
ALTER DATABASE ADD LOGFILE GROUP 5 ('/opt/oracle/oradata/FREE/redo05.log') SIZE 200M;

-- Đẩy group 1, 2 sang INACTIVE rồi xoá (thử lại vài lần vì archiver/checkpoint chạy bất đồng bộ)
DECLARE
  PROCEDURE drop_group(g NUMBER) IS
    st VARCHAR2(16);
  BEGIN
    FOR i IN 1 .. 30 LOOP
      SELECT status INTO st FROM v$log WHERE group# = g;
      IF st IN ('INACTIVE', 'UNUSED') THEN
        EXECUTE IMMEDIATE 'ALTER DATABASE DROP LOGFILE GROUP ' || g;
        DBMS_OUTPUT.PUT_LINE('dropped redo group ' || g);
        RETURN;
      END IF;
      IF st = 'CURRENT' THEN
        EXECUTE IMMEDIATE 'ALTER SYSTEM SWITCH LOGFILE';
      END IF;
      EXECUTE IMMEDIATE 'ALTER SYSTEM CHECKPOINT GLOBAL';
      DBMS_SESSION.SLEEP(1);
    END LOOP;
    RAISE_APPLICATION_ERROR(-20001, 'redo group ' || g || ' still not INACTIVE');
  END;
BEGIN
  drop_group(1);
  drop_group(2);
END;
/
EXIT
