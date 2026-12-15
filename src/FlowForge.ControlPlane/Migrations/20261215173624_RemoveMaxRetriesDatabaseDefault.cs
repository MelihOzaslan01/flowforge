using Microsoft.EntityFrameworkCore.Migrations;

#nullable disable

namespace FlowForge.ControlPlane.Migrations
{
    /// <inheritdoc />
    public partial class RemoveMaxRetriesDatabaseDefault : Migration
    {
        /// <inheritdoc />
        protected override void Up(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AlterColumn<int>(
                name: "max_retries",
                table: "job_steps",
                type: "integer",
                nullable: false,
                oldClrType: typeof(int),
                oldType: "integer",
                oldDefaultValue: 3);

            // The seeded chaos job asked for maxRetries 0 on GenerateReport but got the old database
            // default of 3, so its 30% chaos failures were always retried away. Restore the intended
            // value for that one seeded row; rows created through the API cannot be told apart.
            migrationBuilder.Sql("""
                UPDATE job_steps
                SET max_retries = 0
                FROM jobs
                WHERE jobs.id = job_steps.job_id
                  AND jobs.name = 'monthly-sales-report-chaos'
                  AND job_steps.step_no = 3
                  AND job_steps.step_type = 'GenerateReport'
                  AND job_steps.max_retries = 3;
                """);
        }

        /// <inheritdoc />
        protected override void Down(MigrationBuilder migrationBuilder)
        {
            migrationBuilder.AlterColumn<int>(
                name: "max_retries",
                table: "job_steps",
                type: "integer",
                nullable: false,
                defaultValue: 3,
                oldClrType: typeof(int),
                oldType: "integer");
        }
    }
}
