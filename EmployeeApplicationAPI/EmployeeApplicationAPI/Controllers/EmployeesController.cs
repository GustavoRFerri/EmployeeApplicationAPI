using Confluent.Kafka;
using EmployeeApplicationAPI.Database;
using EmployeeApplicationAPI.Models;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using System.Text.Json;
using System.Threading.Tasks;

namespace EmployeeApplicationAPI.Controllers
{
    [ApiController]
    [Route("[controller]")]
    public class EmployeesController : ControllerBase
    {
        private readonly ILogger<EmployeesController> _logger;
        private readonly EmployeeDbContext _dbContext;

        public EmployeesController(EmployeeDbContext dbContext, ILogger<EmployeesController> logger)
        {
            _logger = logger;
            _dbContext = dbContext;
        }


        [HttpGet(Name = "GetEmployees")]
        public async Task<IEnumerable<Employee>> GetEmployees()
        {
            _logger.LogInformation("Requesting all employess");
            return await _dbContext.Employees.ToListAsync();
        }


        [HttpPost(Name = "AddEmployee")]
        public async Task<ActionResult<Employee>> CreateEmployee(string name, string surname)
        {
            _logger.LogInformation("Adding a new employee with id: ");
            var employee = new Employee(Guid.NewGuid(), name, surname);
            try
            {
                _dbContext.Employees.Add(employee);
                await _dbContext.SaveChangesAsync();

                //var message = new Message<string, string>()
                //{
                //    Key = employee.Id.ToString(),
                //    Value = JsonSerializer.Serialize(employee)
                //};

                //client
                var producerConfig = new ProducerConfig()
                {
                    BootstrapServers = "localhost:9092",
                    Acks = Acks.All
                };

                var producer = new ProducerBuilder<string, string>(producerConfig)
                    //.SetKeySerializer(new Confluent.Kafka.Serializers.GuidSerializer())
                    //.SetValueSerializer(new Confluent.Kafka.Serializers.Utf8Serializer())
                    .Build();

                await producer.ProduceAsync("employeeTopic", new Message<string, string>()
                {
                    Key = employee.Id.ToString(),
                    Value = JsonSerializer.Serialize(employee)
                });

                producer.Dispose();

                // broker 1  broker 2 (ISR)
            }
            catch (Exception ex)
            {
                ;
                
            }

            return CreatedAtAction(nameof(GetEmployees), new { id = employee.Id }, employee);
        }
    }
}
