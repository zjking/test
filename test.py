import requests
import time
import threading
import queue
import json
import socket
import argparse
from datetime import datetime
import statistics
import os

class CloudIntelligenceAcceptanceTool:
    def __init__(self, host, port=80, api_key=None, test_duration=60, concurrency_levels=[1, 5, 10, 20]):
        """
        初始化验收工具
        :param host: 一体机主机地址
        :param port: 端口号，默认80
        :param api_key: API密钥
        :param test_duration: 性能测试持续时间(秒)
        :param concurrency_levels: 并发测试级别列表
        """
        self.host = host
        self.port = port
        self.api_key = api_key
        self.base_url = f"http://{host}:{port}" if port != 80 else f"http://{host}"
        self.test_duration = test_duration
        self.concurrency_levels = concurrency_levels
        self.results = {
            "connectivity": None,
            "api_key_validation": None,
            "performance": {}
        }
        self.test_log = []
        
    def log(self, message):
        """记录测试日志"""
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_entry = f"[{timestamp}] {message}"
        print(log_entry)
        self.test_log.append(log_entry)
        
    def test_connectivity(self):
        """测试与一体机的网络联通性"""
        self.log("开始联通性测试...")
        
        # 尝试TCP连接
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(5)
                result = s.connect_ex((self.host, self.port))
                if result == 0:
                    self.log(f"TCP连接测试成功: {self.host}:{self.port}")
                else:
                    self.log(f"TCP连接测试失败: {self.host}:{self.port}")
                    self.results["connectivity"] = False
                    return False
        except Exception as e:
            self.log(f"TCP连接测试出错: {str(e)}")
            self.results["connectivity"] = False
            return False
        
        # 尝试HTTP请求
        try:
            response = requests.get(f"{self.base_url}/health", timeout=10)
            if response.status_code == 200:
                self.log("HTTP健康检查成功")
                self.results["connectivity"] = True
                return True
            else:
                self.log(f"HTTP健康检查失败，状态码: {response.status_code}")
                self.results["connectivity"] = False
                return False
        except Exception as e:
            self.log(f"HTTP请求出错: {str(e)}")
            self.results["connectivity"] = False
            return False
    
    def validate_api_key(self):
        """验证API KEY的有效性"""
        if not self.api_key:
            self.log("未提供API KEY，跳过验证")
            self.results["api_key_validation"] = None
            return None
            
        self.log("开始API KEY验证...")
        try:
            headers = {
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json"
            }
            response = requests.post(
                f"{self.base_url}/api/validate-key",
                headers=headers,
                timeout=10
            )
            
            if response.status_code == 200:
                result = response.json()
                if result.get("valid", False):
                    self.log("API KEY验证成功")
                    self.results["api_key_validation"] = True
                    return True
                else:
                    self.log(f"API KEY验证失败: {result.get('message', '未知错误')}")
                    self.results["api_key_validation"] = False
                    return False
            else:
                self.log(f"API KEY验证请求失败，状态码: {response.status_code}")
                self.results["api_key_validation"] = False
                return False
                
        except Exception as e:
            self.log(f"API KEY验证出错: {str(e)}")
            self.results["api_key_validation"] = False
            return False
    
    def _performance_test_worker(self, q, results, model_endpoint, input_data):
        """性能测试工作线程"""
        while not q.empty():
            task_id = q.get()
            start_time = time.time()
            
            try:
                headers = {
                    "Authorization": f"Bearer {self.api_key}",
                    "Content-Type": "application/json"
                }
                response = requests.post(
                    f"{self.base_url}{model_endpoint}",
                    headers=headers,
                    json=input_data,
                    timeout=30
                )
                
                end_time = time.time()
                latency = (end_time - start_time) * 1000  # 转换为毫秒
                
                if response.status_code == 200:
                    results.append({
                        "task_id": task_id,
                        "success": True,
                        "latency_ms": latency,
                        "status_code": response.status_code
                    })
                else:
                    results.append({
                        "task_id": task_id,
                        "success": False,
                        "latency_ms": latency,
                        "status_code": response.status_code,
                        "error": f"HTTP error {response.status_code}"
                    })
                    
            except Exception as e:
                end_time = time.time()
                latency = (end_time - start_time) * 1000
                results.append({
                    "task_id": task_id,
                    "success": False,
                    "latency_ms": latency,
                    "error": str(e)
                })
            
            q.task_done()
    
    def test_model_performance(self, model_endpoint="/api/model/predict", input_data=None):
        """
        测试模型性能（并发和吞吐量）
        :param model_endpoint: 模型API端点
        :param input_data: 测试用的输入数据
        """
        if not self.results["connectivity"]:
            self.log("联通性测试失败，无法进行性能测试")
            return False
            
        if self.results["api_key_validation"] is False:
            self.log("API KEY验证失败，无法进行性能测试")
            return False
        
        # 使用默认测试数据如果未提供
        if input_data is None:
            input_data = {
                "prompt": "这是一个性能测试请求",
                "max_tokens": 100,
                "temperature": 0.7
            }
        
        self.log(f"开始模型性能测试，端点: {model_endpoint}")
        
        for concurrency in self.concurrency_levels:
            self.log(f"测试并发级别: {concurrency}")
            
            # 创建任务队列
            task_queue = queue.Queue()
            for i in range(1000):  # 准备足够多的任务
                task_queue.put(i)
            
            results = []
            threads = []
            start_time = time.time()
            
            # 创建工作线程
            for _ in range(concurrency):
                thread = threading.Thread(
                    target=self._performance_test_worker,
                    args=(task_queue, results, model_endpoint, input_data)
                )
                thread.start()
                threads.append(thread)
            
            # 监控测试时间，超时后停止
            while time.time() - start_time < self.test_duration and any(t.is_alive() for t in threads):
                time.sleep(1)
            
            # 等待所有线程完成
            for thread in threads:
                thread.join(timeout=5)
            
            end_time = time.time()
            test_duration = end_time - start_time
            
            # 计算性能指标
            successful_tasks = [r for r in results if r["success"]]
            total_tasks = len(results)
            success_rate = len(successful_tasks) / total_tasks * 100 if total_tasks > 0 else 0
            
            throughput = total_tasks / test_duration  # 每秒处理请求数
            
            # 计算延迟统计
            latencies = [r["latency_ms"] for r in successful_tasks]
            if latencies:
                avg_latency = statistics.mean(latencies)
                p95_latency = self._percentile(latencies, 95)
                max_latency = max(latencies)
                min_latency = min(latencies)
            else:
                avg_latency = p95_latency = max_latency = min_latency = 0
            
            # 记录结果
            self.results["performance"][concurrency] = {
                "concurrency": concurrency,
                "test_duration_sec": test_duration,
                "total_tasks": total_tasks,
                "successful_tasks": len(successful_tasks),
                "success_rate": success_rate,
                "throughput": throughput,
                "latency": {
                    "average_ms": avg_latency,
                    "p95_ms": p95_latency,
                    "max_ms": max_latency,
                    "min_ms": min_latency
                }
            }
            
            # 打印当前并发级别的结果摘要
            self.log(f"并发 {concurrency} 测试结果:")
            self.log(f"  测试时长: {test_duration:.2f}秒")
            self.log(f"  总请求数: {total_tasks}")
            self.log(f"  成功请求数: {len(successful_tasks)}")
            self.log(f"  成功率: {success_rate:.2f}%")
            self.log(f"  吞吐量: {throughput:.2f}请求/秒")
            if latencies:
                self.log(f"  延迟 - 平均: {avg_latency:.2f}ms, P95: {p95_latency:.2f}ms, 最大: {max_latency:.2f}ms")
        
        return True
    
    def _percentile(self, data, percentile):
        """计算百分位数"""
        data_sorted = sorted(data)
        n = len(data_sorted)
        if n == 0:
            return 0
        index = (percentile / 100) * (n - 1)
        floor = int(index)
        remainder = index - floor
        if floor + 1 < n:
            return data_sorted[floor] + remainder * (data_sorted[floor + 1] - data_sorted[floor])
        else:
            return data_sorted[floor]
    
    def run_full_test_suite(self, model_endpoint="/api/model/predict", input_data=None):
        """运行完整的验收测试套件"""
        self.log("===== 开始移动云智算一体机验收测试 =====")
        
        # 依次运行各项测试
        connectivity_ok = self.test_connectivity()
        api_key_ok = self.validate_api_key() if connectivity_ok else False
        performance_ok = self.test_model_performance(model_endpoint, input_data) if connectivity_ok and (api_key_ok or self.api_key is None) else False
        
        self.log("===== 验收测试完成 =====")
        self.generate_report()
        
        return {
            "overall_passed": connectivity_ok and (api_key_ok or self.api_key is None) and performance_ok,
            "details": self.results
        }
    
    def generate_report(self, output_file="acceptance_test_report.json"):
        """生成测试报告"""
        report = {
            "test_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "target_host": self.host,
            "target_port": self.port,
            "results": self.results,
            "log": self.test_log
        }
        
        # 保存为JSON文件
        with open(output_file, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2)
        
        self.log(f"测试报告已保存至: {os.path.abspath(output_file)}")
        
        # 打印简要报告
        print("\n===== 测试摘要 =====")
        print(f"联通性测试: {'通过' if self.results['connectivity'] else '失败'}")
        print(f"API KEY验证: {'通过' if self.results['api_key_validation'] else '未通过' if self.results['api_key_validation'] is not None else '未测试'}")
        
        if self.results["performance"]:
            print("\n性能测试摘要:")
            for concurrency, data in self.results["performance"].items():
                print(f"  并发 {concurrency}:")
                print(f"    吞吐量: {data['throughput']:.2f}请求/秒")
                print(f"    成功率: {data['success_rate']:.2f}%")
                print(f"    平均延迟: {data['latency']['average_ms']:.2f}ms")


if __name__ == "__main__":
    # 解析命令行参数
    parser = argparse.ArgumentParser(description="移动云智算一体机验收工具")
    parser.add_argument("--host", required=True, help="一体机主机地址或IP")
    parser.add_argument("--port", type=int, default=80, help="端口号，默认80")
    parser.add_argument("--api-key", help="API访问密钥")
    parser.add_argument("--duration", type=int, default=60, help="性能测试持续时间(秒)，默认60秒")
    parser.add_argument("--concurrency", nargs="+", type=int, default=[1, 5, 10, 20], 
                      help="并发测试级别，默认 [1, 5, 10, 20]")
    parser.add_argument("--endpoint", default="/api/model/predict", help="模型API端点")
    
    args = parser.parse_args()
    
    # 创建并运行验收工具
    tool = CloudIntelligenceAcceptanceTool(
        host=args.host,
        port=args.port,
        api_key=args.api_key,
        test_duration=args.duration,
        concurrency_levels=args.concurrency
    )
    
    # 可以根据实际模型调整测试输入数据
    test_input_data = {
        "prompt": "这是一个用于性能测试的示例输入",
        "max_tokens": 100,
        "temperature": 0.7,
        "top_p": 0.9
    }
    
    # 运行完整测试套件
    tool.run_full_test_suite(
        model_endpoint=args.endpoint,
        input_data=test_input_data
    )
